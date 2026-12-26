//! Pure workflow compiler (`salt-workflow`): `Workflow (AST) -> validate -> WorkflowIr -> ExecutionPlan`.
//!
//! Contains **zero I/O** and **zero async runtime** dependencies. All structural errors,
//! missing step references, cycle detection, and expression syntax errors surface here
//! before any HTTP request is executed.

pub mod mermaid;
pub use mermaid::to_mermaid;

use indexmap::IndexMap;
use salt_error::{Result, SaltError};
use salt_expr::ScriptEngine;
use salt_model::{Edge, OnError, Step, StepKind, Workflow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};

/// Severity of a compiler [`Diagnostic`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Error,
    Warning,
}

/// Structured compiler diagnostic emitted during workflow validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub severity: Severity,
    pub step_id: Option<String>,
    pub message: String,
}

/// Validated, topologically sorted Intermediate Representation of a [`Workflow`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowIr {
    pub id: String,
    pub name: String,
    pub version: u32,
    /// Steps in deterministic topological execution order.
    pub ordered_steps: Vec<Step>,
    /// Map from `step_id` to outgoing dependency [`Edge`]s.
    pub outgoing_edges: IndexMap<String, Vec<Edge>>,
    /// Map from `step_id` to incoming dependency step IDs.
    pub incoming_deps: IndexMap<String, Vec<String>>,
    /// Declared input parameters.
    pub inputs: Vec<salt_model::ParamDecl>,
    /// Named environments from the workflow definition.
    pub environments: IndexMap<String, IndexMap<String, Value>>,
    /// Output expression bindings (`name -> rhai expr`).
    pub outputs: IndexMap<String, String>,
    /// Workflow-level wall-clock budget in milliseconds (`None` = unbounded).
    #[serde(default)]
    pub budget_ms: Option<u64>,
    /// Non-fatal compiler warnings.
    pub diagnostics: Vec<Diagnostic>,
}

/// Concrete per-run execution plan with resolved input parameters and environment variables.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub ir: WorkflowIr,
    pub resolved_inputs: IndexMap<String, Value>,
    pub resolved_env: IndexMap<String, Value>,
}

/// Maximum allowed nesting depth for `SubWorkflow` steps.
pub const MAX_SUBWORKFLOW_DEPTH: usize = 5;

impl WorkflowIr {
    /// Validates and lowers a [`Workflow`] AST into a topologically sorted [`WorkflowIr`].
    pub fn compile(workflow: &Workflow, engine: &dyn ScriptEngine) -> Result<Self> {
        Self::compile_with_depth(workflow, engine, 0)
    }

    fn compile_with_depth(
        workflow: &Workflow,
        engine: &dyn ScriptEngine,
        depth: usize,
    ) -> Result<Self> {
        if depth > MAX_SUBWORKFLOW_DEPTH {
            return Err(SaltError::validation(format!(
                "sub-workflow nesting depth exceeds maximum ({MAX_SUBWORKFLOW_DEPTH})"
            )));
        }
        let mut diagnostics = Vec::new();
        let mut step_map: IndexMap<String, Step> = IndexMap::new();

        if workflow.steps.is_empty() {
            return Err(SaltError::validation("workflow must contain at least one step"));
        }

        // 1. Check duplicate step IDs and pre-compile expressions.
        for step in &workflow.steps {
            if step.id.trim().is_empty() {
                return Err(SaltError::validation("step id cannot be empty"));
            }
            if step_map.contains_key(&step.id) {
                return Err(SaltError::validation(format!(
                    "duplicate step id `{}`",
                    step.id
                )));
            }
            validate_step_expressions(step, engine, depth)?;
            step_map.insert(step.id.clone(), step.clone());
        }

        // 2. Validate branch and goto targets exist.
        for step in &workflow.steps {
            if let OnError::Goto { target } = &step.on_error {
                if !step_map.contains_key(target) {
                    return Err(SaltError::validation(format!(
                        "step `{}` on_error.goto references unknown target `{}`",
                        step.id, target
                    )));
                }
            }
            if let StepKind::Branch(b) = &step.kind {
                if !step_map.contains_key(&b.then_step) {
                    return Err(SaltError::validation(format!(
                        "branch step `{}` references unknown `then_step` `{}`",
                        step.id, b.then_step
                    )));
                }
                if let Some(ref else_id) = b.else_step {
                    if !step_map.contains_key(else_id) {
                        return Err(SaltError::validation(format!(
                            "branch step `{}` references unknown `else_step` `{}`",
                            step.id, else_id
                        )));
                    }
                }
            }
        }

        // 3. Build adjacency list and in-degree table from explicit edges.
        let mut outgoing_edges: IndexMap<String, Vec<Edge>> = IndexMap::new();
        let mut incoming_deps: IndexMap<String, Vec<String>> = IndexMap::new();
        let mut in_degree: HashMap<String, usize> = HashMap::new();

        for id in step_map.keys() {
            outgoing_edges.insert(id.clone(), Vec::new());
            incoming_deps.insert(id.clone(), Vec::new());
            in_degree.insert(id.clone(), 0);
        }

        for edge in &workflow.edges {
            if !step_map.contains_key(&edge.from) {
                return Err(SaltError::validation(format!(
                    "edge references unknown source step `{}`",
                    edge.from
                )));
            }
            if !step_map.contains_key(&edge.to) {
                return Err(SaltError::validation(format!(
                    "edge references unknown target step `{}`",
                    edge.to
                )));
            }
            if edge.from == edge.to {
                return Err(SaltError::cycle(format!(
                    "self-loop detected on step `{}`",
                    edge.from
                )));
            }
            if let Some(ref guard) = edge.guard {
                engine.compile_check(guard)?;
            }

            outgoing_edges
                .entry(edge.from.clone())
                .or_default()
                .push(edge.clone());
            incoming_deps
                .entry(edge.to.clone())
                .or_default()
                .push(edge.from.clone());
            *in_degree.entry(edge.to.clone()).or_insert(0) += 1;
        }

        // 3b. Synthesize incoming edges from each branch step to its then/else
        // targets. This ensures branch-only targets are NOT treated as DAG
        // sources by the executor's ready-queue; without this, a step that
        // appears only as a `then_step`/`else_step` (and not in the explicit
        // `edges:` list) would race against the branch itself at layer 0 and
        // execute before the branch's skip verdict could prune the untaken
        // side.
        for step in &workflow.steps {
            let StepKind::Branch(b) = &step.kind else {
                continue;
            };
            let mut targets: Vec<&str> = vec![b.then_step.as_str()];
            if let Some(ref else_id) = b.else_step {
                targets.push(else_id.as_str());
            }
            for target in targets {
                let already = incoming_deps
                    .get(target)
                    .map(|v| v.iter().any(|d| d == &step.id))
                    .unwrap_or(false);
                if already {
                    continue;
                }
                outgoing_edges
                    .entry(step.id.clone())
                    .or_default()
                    .push(Edge {
                        from: step.id.clone(),
                        to: target.to_string(),
                        guard: None,
                    });
                incoming_deps
                    .entry(target.to_string())
                    .or_default()
                    .push(step.id.clone());
                *in_degree.entry(target.to_string()).or_insert(0) += 1;
            }
        }

        // 4. Validate output expressions.
        for (out_name, expr) in &workflow.outputs {
            if out_name.trim().is_empty() {
                return Err(SaltError::validation("output binding name cannot be empty"));
            }
            engine.compile_check(expr)?;
        }

        // 5. Kahn's topological sort (preserving authored order for ties).
        let mut queue: VecDeque<String> = VecDeque::new();
        for id in step_map.keys() {
            if in_degree.get(id).copied().unwrap_or(0) == 0 {
                queue.push_back(id.clone());
            }
        }

        let mut ordered_ids = Vec::with_capacity(step_map.len());
        let mut visited = HashSet::new();

        while let Some(curr) = queue.pop_front() {
            if !visited.insert(curr.clone()) {
                continue;
            }
            ordered_ids.push(curr.clone());

            if let Some(edges) = outgoing_edges.get(&curr) {
                for edge in edges {
                    if let Some(deg) = in_degree.get_mut(&edge.to) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(edge.to.clone());
                        }
                    }
                }
            }
        }

        if ordered_ids.len() != step_map.len() {
            let stuck: Vec<String> = step_map
                .keys()
                .filter(|id| !visited.contains(*id))
                .cloned()
                .collect();
            return Err(SaltError::cycle(format!(
                "cycle detected involving steps: {}",
                stuck.join(", ")
            )));
        }

        // Emit helpful warning if multiple disconnected roots exist without explicit edges.
        let root_count = incoming_deps.values().filter(|v| v.is_empty()).count();
        if workflow.edges.is_empty() && workflow.steps.len() > 1 && root_count > 1 {
            diagnostics.push(Diagnostic {
                severity: Severity::Warning,
                step_id: None,
                message: "workflow has multiple steps with no explicit edges; steps will execute in authored order".into(),
            });
        }

        let ordered_steps = ordered_ids
            .into_iter()
            .filter_map(|id| step_map.shift_remove(&id))
            .collect();

        Ok(Self {
            id: workflow.id.clone(),
            name: workflow.name.clone(),
            version: workflow.version,
            ordered_steps,
            outgoing_edges,
            incoming_deps,
            inputs: workflow.inputs.clone(),
            environments: workflow.environments.clone(),
            outputs: workflow.outputs.clone(),
            budget_ms: workflow.budget_ms,
            diagnostics,
        })
    }

    /// Creates a concrete [`ExecutionPlan`] by binding runtime `inputs` and selecting `env_name`.
    pub fn plan(
        self,
        provided_inputs: &IndexMap<String, Value>,
        env_name: Option<&str>,
    ) -> Result<ExecutionPlan> {
        let mut resolved_inputs = IndexMap::new();
        for decl in &self.inputs {
            if let Some(val) = provided_inputs.get(&decl.name) {
                resolved_inputs.insert(decl.name.clone(), val.clone());
            } else if let Some(ref default_val) = decl.default {
                resolved_inputs.insert(decl.name.clone(), default_val.clone());
            } else if decl.required {
                return Err(SaltError::validation(format!(
                    "missing required workflow input `{}`",
                    decl.name
                )));
            }
        }
        // Also pass through any extra ad-hoc inputs.
        for (k, v) in provided_inputs {
            resolved_inputs.entry(k.clone()).or_insert_with(|| v.clone());
        }

        let resolved_env = if let Some(name) = env_name {
            self.environments
                .get(name)
                .cloned()
                .ok_or_else(|| SaltError::config(format!("unknown environment `{name}`")))?
        } else if let Some(default_env) = self.environments.get("default") {
            default_env.clone()
        } else {
            IndexMap::new()
        };

        Ok(ExecutionPlan {
            ir: self,
            resolved_inputs,
            resolved_env,
        })
    }
}

fn validate_step_expressions(
    step: &Step,
    engine: &dyn ScriptEngine,
    depth: usize,
) -> Result<()> {
    match &step.kind {
        StepKind::Request(req_step) => {
            if let Some(ref pre) = req_step.request.pre_script {
                engine.compile_check(pre)?;
            }
            if let Some(ref post) = req_step.request.post_script {
                engine.compile_check(post)?;
            }
        }
        StepKind::Script(s) => engine.compile_check(&s.code)?,
        StepKind::Branch(b) => engine.compile_check(&b.condition)?,
        StepKind::Loop(l) => {
            if let Some(ref over) = l.over {
                engine.compile_check(over)?;
                // Best-effort iterable type check. We dry-run `over` against an
                // empty scope; if it succeeds and yields a non-array (e.g. a
                // number, string, or object), we reject at compile time. If the
                // eval fails because the expression needs real inputs/env/steps
                // data, we silently skip and let runtime catch any issue.
                if let Ok(val) = engine.eval_value(over, &salt_expr::EvalScope::default()) {
                    if !val.is_array() {
                        return Err(SaltError::validation(format!(
                            "loop step `{}`: `over` expression `{}` must evaluate to an array; got {}",
                            step.id,
                            over,
                            json_type_label(&val)
                        )));
                    }
                }
            }
            if let Some(ref w) = l.while_expr {
                engine.compile_check(w)?;
                // Same best-effort check: `while_expr` must yield a bool.
                if let Ok(val) = engine.eval_value(w, &salt_expr::EvalScope::default()) {
                    if !val.is_boolean() {
                        return Err(SaltError::validation(format!(
                            "loop step `{}`: `while` expression `{}` must evaluate to a boolean; got {}",
                            step.id,
                            w,
                            json_type_label(&val)
                        )));
                    }
                }
            }
            if l.over.is_none() && l.while_expr.is_none() {
                return Err(SaltError::validation(format!(
                    "loop step `{}` must specify either `over` or `while_expr`",
                    step.id
                )));
            }
            for child in &l.steps {
                validate_step_expressions(child, engine, depth)?;
            }
        }
        StepKind::Parallel(p) => {
            for child in &p.steps {
                validate_step_expressions(child, engine, depth)?;
            }
        }
        StepKind::SubWorkflow(sw) => {
            for expr in sw.inputs.values() {
                engine.compile_check(expr)?;
            }
            WorkflowIr::compile_with_depth(&sw.workflow, engine, depth + 1)?;
        }
        StepKind::WaitFor(w) => engine.compile_check(&w.until)?,
        StepKind::Delay(_)
        | StepKind::Assert(_)
        | StepKind::Checkpoint(_)
        | StepKind::Webhook(_) => {}
        _ => {}
    }
    Ok(())
}

fn json_type_label(val: &Value) -> &'static str {
    match val {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_expr::RhaiEngine;
    use salt_model::{DelayStep, ParamDecl};
    use serde_json::json;

    fn delay_step(id: &str) -> Step {
        Step {
            id: id.into(),
            name: None,
            on_error: Default::default(),
            timeout_ms: None,
            kind: StepKind::Delay(DelayStep { duration_ms: 1 }),
        }
    }

    #[test]
    fn compile_topologically_sorts_dag() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "dag".into(),
            name: "DAG".into(),
            version: 1,
            inputs: vec![ParamDecl {
                name: "user_id".into(),
                required: true,
                default: None,
            }],
            environments: IndexMap::new(),
            steps: vec![delay_step("c"), delay_step("a"), delay_step("b")],
            edges: vec![
                Edge {
                    from: "a".into(),
                    to: "b".into(),
                    guard: None,
                },
                Edge {
                    from: "b".into(),
                    to: "c".into(),
                    guard: None,
                },
            ],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let ir = WorkflowIr::compile(&wf, &engine).expect("compile dag");
        let order: Vec<&str> = ir.ordered_steps.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(order, vec!["a", "b", "c"]);

        let mut inputs = IndexMap::new();
        inputs.insert("user_id".into(), json!(99));
        let plan = ir.plan(&inputs, None).expect("plan");
        assert_eq!(plan.resolved_inputs.get("user_id"), Some(&json!(99)));
    }

    #[test]
    fn compile_rejects_cycles() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "cyc".into(),
            name: "Cycle".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![delay_step("a"), delay_step("b")],
            edges: vec![
                Edge {
                    from: "a".into(),
                    to: "b".into(),
                    guard: None,
                },
                Edge {
                    from: "b".into(),
                    to: "a".into(),
                    guard: None,
                },
            ],
            outputs: IndexMap::new(),
            budget_ms: None,
        };

        let engine = RhaiEngine::new();
        let err = WorkflowIr::compile(&wf, &engine).expect_err("must detect cycle");
        assert!(err.to_string().contains("TS-1102"));
    }

    #[test]
    fn plan_rejects_missing_required_input() {
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "req_in".into(),
            name: "Req".into(),
            version: 1,
            inputs: vec![ParamDecl {
                name: "token".into(),
                required: true,
                default: None,
            }],
            environments: IndexMap::new(),
            steps: vec![delay_step("a")],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        let engine = RhaiEngine::new();
        let ir = WorkflowIr::compile(&wf, &engine).expect("compile");
        let err = ir.plan(&IndexMap::new(), None).expect_err("missing input");
        assert!(err.to_string().contains("TS-1101"));
    }

    #[test]
    fn property_random_dags_preserve_topological_order() {
        let engine = RhaiEngine::new();
        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_u64 = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };

        for trial in 0..25 {
            let n = 4 + (next_u64() % 10) as usize;
            let mut steps: Vec<Step> = (0..n).map(|i| delay_step(&format!("s{i}"))).collect();
            // Shuffle steps deterministically so authored order != topological order.
            for i in (1..n).rev() {
                let j = (next_u64() as usize) % (i + 1);
                steps.swap(i, j);
            }

            let mut edges = Vec::new();
            for i in 0..n {
                for j in (i + 1)..n {
                    if (next_u64() % 3) == 0 {
                        edges.push(Edge {
                            from: format!("s{i}"),
                            to: format!("s{j}"),
                            guard: None,
                        });
                    }
                }
            }

            let wf = Workflow {
                api_version: "salt/v1".into(),
                kind: "Workflow".into(),
                id: format!("rand_{trial}"),
                name: "Random DAG".into(),
                version: 1,
                inputs: vec![],
                environments: IndexMap::new(),
                steps,
                edges: edges.clone(),
                outputs: IndexMap::new(),
                budget_ms: None,
            };

            let ir = WorkflowIr::compile(&wf, &engine).expect("acyclic DAG must compile");
            let pos: HashMap<&str, usize> = ir
                .ordered_steps
                .iter()
                .enumerate()
                .map(|(idx, s)| (s.id.as_str(), idx))
                .collect();

            for edge in &edges {
                assert!(
                    pos[edge.from.as_str()] < pos[edge.to.as_str()],
                    "trial {trial}: {} must precede {}",
                    edge.from,
                    edge.to
                );
            }

            // Golden determinism: compiling twice produces identical IR.
            let ir2 = WorkflowIr::compile(&wf, &engine).expect("second compile");
            assert_eq!(ir, ir2);
        }
    }

    #[test]
    fn compile_rejects_excessive_subworkflow_depth_and_bad_goto() {
        use salt_model::SubWorkflowStep;

        let engine = RhaiEngine::new();
        let mut bad_goto = delay_step("a");
        bad_goto.on_error = OnError::Goto {
            target: "missing".into(),
        };
        let wf_goto = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "bad_goto".into(),
            name: "Bad Goto".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![bad_goto],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        assert!(WorkflowIr::compile(&wf_goto, &engine).is_err());

        let mut nested = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "leaf".into(),
            name: "Leaf".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![delay_step("d")],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        for depth in 0..=MAX_SUBWORKFLOW_DEPTH {
            nested = Workflow {
                api_version: "salt/v1".into(),
                kind: "Workflow".into(),
                id: format!("lvl_{depth}"),
                name: "Nested".into(),
                version: 1,
                inputs: vec![],
                environments: IndexMap::new(),
                steps: vec![Step {
                    id: "sw".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::SubWorkflow(SubWorkflowStep {
                        workflow: Box::new(nested),
                        inputs: IndexMap::new(),
                    }),
                }],
                edges: vec![],
                outputs: IndexMap::new(),
                budget_ms: None,
            };
        }
        assert!(WorkflowIr::compile(&nested, &engine).is_err());
    }

    fn loop_workflow(over: &str) -> Workflow {
        use salt_model::LoopStep;
        Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "loop_wf".into(),
            name: "Loop WF".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![Step {
                id: "lp".into(),
                name: None,
                on_error: OnError::Fail,
                timeout_ms: None,
                kind: StepKind::Loop(LoopStep {
                    over: Some(over.into()),
                    while_expr: None,
                    max_iterations: 10,
                    steps: vec![delay_step("inner")],
                }),
            }],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        }
    }

    #[test]
    fn loop_over_scalar_literal_is_rejected() {
        let engine = RhaiEngine::new();
        let wf = loop_workflow("42");
        let err = WorkflowIr::compile(&wf, &engine).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("must evaluate to an array"), "{msg}");
        assert!(msg.contains("a number"), "{msg}");
    }

    #[test]
    fn loop_over_string_literal_is_rejected() {
        let engine = RhaiEngine::new();
        let wf = loop_workflow("\"not iterable\"");
        let err = WorkflowIr::compile(&wf, &engine).unwrap_err();
        assert!(format!("{err}").contains("a string"));
    }

    #[test]
    fn loop_over_array_literal_compiles() {
        let engine = RhaiEngine::new();
        let wf = loop_workflow("[1, 2, 3]");
        WorkflowIr::compile(&wf, &engine).expect("array literal compiles");
    }

    #[test]
    fn loop_over_range_literal_compiles() {
        // Enabled by the matching dynamic_to_json change in salt-expr —
        // `1..=3` is now treated as an array after serialization.
        let engine = RhaiEngine::new();
        let wf = loop_workflow("1..=3");
        WorkflowIr::compile(&wf, &engine).expect("range literal compiles");
    }

    #[test]
    fn loop_over_expression_needing_runtime_data_skips_check() {
        // `inputs.item_count` fails to evaluate against an empty scope
        // (fail_on_invalid_map_property=false gives `()`), so the eval errors
        // out and the compile-time check silently defers to runtime.
        let engine = RhaiEngine::new();
        let wf = loop_workflow("range(inputs.item_count)");
        WorkflowIr::compile(&wf, &engine).expect("runtime-dependent expr compiles");
    }

    #[test]
    fn branch_targets_are_synthesized_as_predecessors() {
        use salt_model::{AssertStep, BranchStep};
        let engine = RhaiEngine::new();
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "branch_targets".into(),
            name: "Branch target orphan check".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "gate".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Branch(BranchStep {
                        condition: "true".into(),
                        then_step: "yes".into(),
                        else_step: Some("no".into()),
                    }),
                },
                Step {
                    id: "yes".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Assert(AssertStep {
                        assertions: vec![],
                    }),
                },
                Step {
                    id: "no".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Assert(AssertStep {
                        assertions: vec![],
                    }),
                },
            ],
            // Note: zero explicit edges — `yes`/`no` are reachable only via the
            // branch's then_step/else_step. Before this fix they would sit at
            // layer 0 and race the branch itself.
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        let ir = WorkflowIr::compile(&wf, &engine).expect("compile");
        let yes_deps = ir
            .incoming_deps
            .get("yes")
            .expect("yes has incoming_deps entry");
        assert!(
            yes_deps.iter().any(|d| d == "gate"),
            "`yes` must list `gate` as a predecessor (got {yes_deps:?})"
        );
        let no_deps = ir
            .incoming_deps
            .get("no")
            .expect("no has incoming_deps entry");
        assert!(
            no_deps.iter().any(|d| d == "gate"),
            "`no` must list `gate` as a predecessor (got {no_deps:?})"
        );
        // Sort order must place the branch before both of its targets.
        let pos = |id: &str| ir.ordered_steps.iter().position(|s| s.id == id).unwrap();
        assert!(pos("gate") < pos("yes"));
        assert!(pos("gate") < pos("no"));
    }

    #[test]
    fn explicit_branch_edge_does_not_duplicate_predecessor() {
        use salt_model::{AssertStep, BranchStep};
        let engine = RhaiEngine::new();
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "dup_edge".into(),
            name: "No duplicate predecessors".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![
                Step {
                    id: "gate".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Branch(BranchStep {
                        condition: "true".into(),
                        then_step: "yes".into(),
                        else_step: None,
                    }),
                },
                Step {
                    id: "yes".into(),
                    name: None,
                    on_error: OnError::Fail,
                    timeout_ms: None,
                    kind: StepKind::Assert(AssertStep {
                        assertions: vec![],
                    }),
                },
            ],
            // User already declared the branch -> yes edge explicitly.
            edges: vec![Edge {
                from: "gate".into(),
                to: "yes".into(),
                guard: None,
            }],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        let ir = WorkflowIr::compile(&wf, &engine).expect("compile");
        let yes_deps = ir.incoming_deps.get("yes").unwrap();
        let gate_count = yes_deps.iter().filter(|d| *d == "gate").count();
        assert_eq!(gate_count, 1, "predecessor must not be duplicated");
    }

    #[test]
    fn loop_while_expr_requires_boolean() {
        use salt_model::LoopStep;
        let engine = RhaiEngine::new();
        let wf = Workflow {
            api_version: "salt/v1".into(),
            kind: "Workflow".into(),
            id: "while_wf".into(),
            name: "While WF".into(),
            version: 1,
            inputs: vec![],
            environments: IndexMap::new(),
            steps: vec![Step {
                id: "lp".into(),
                name: None,
                on_error: OnError::Fail,
                timeout_ms: None,
                kind: StepKind::Loop(LoopStep {
                    over: None,
                    while_expr: Some("42".into()),
                    max_iterations: 10,
                    steps: vec![delay_step("inner")],
                }),
            }],
            edges: vec![],
            outputs: IndexMap::new(),
            budget_ms: None,
        };
        let err = WorkflowIr::compile(&wf, &engine).unwrap_err();
        assert!(format!("{err}").contains("must evaluate to a boolean"));
    }
}
