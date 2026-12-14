//! Pure Workflow AST types (YAML-authored representation before IR lowering).

use crate::{Assertion, RequestSpec};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Declarative workflow definition authored in YAML (`api_version: salt/v1`, `kind: Workflow`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workflow {
    #[serde(default = "crate::default_api_version")]
    pub api_version: String,
    #[serde(default = "default_workflow_kind")]
    pub kind: String,
    pub id: String,
    pub name: String,
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default)]
    pub inputs: Vec<ParamDecl>,
    #[serde(default)]
    pub environments: IndexMap<String, IndexMap<String, Value>>,
    pub steps: Vec<Step>,
    #[serde(default)]
    pub edges: Vec<Edge>,
    #[serde(default)]
    pub outputs: IndexMap<String, String>,
    /// Wall-clock budget for a single run, in milliseconds. `None` (the default)
    /// means unbounded. When exceeded the run is aborted with a timeout error
    /// and status [`crate::RunStatus::Failed`].
    #[serde(default)]
    pub budget_ms: Option<u64>,
}

fn default_workflow_kind() -> String {
    "Workflow".to_string()
}

fn default_version() -> u32 {
    1
}

/// Typed workflow input parameter declaration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParamDecl {
    pub name: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Option<Value>,
}

/// Error-handling policy attached to a workflow step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "policy", rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnError {
    #[default]
    Fail,
    Continue,
    Retry {
        max: u32,
        #[serde(default = "default_backoff_ms")]
        backoff_ms: u64,
    },
    Goto {
        target: String,
    },
}

fn default_backoff_ms() -> u64 {
    250
}

/// Join semantics for a [`ParallelStep`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum JoinPolicy {
    #[default]
    All,
    Any,
    First,
}

/// A single node in a [`Workflow`] DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub on_error: OnError,
    /// Maximum wall-clock duration for a single attempt of this step, in milliseconds.
    /// `None` means use the step's own default timeout (if any) or unbounded.
    /// A timed-out attempt participates in retry policy exactly like any other error.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(flatten)]
    pub kind: StepKind,
}

/// Concrete step behavior variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepKind {
    Request(RequestStep),
    Script(ScriptStep),
    Branch(BranchStep),
    Loop(LoopStep),
    Parallel(ParallelStep),
    Delay(DelayStep),
    WaitFor(WaitForStep),
    Assert(AssertStep),
    Checkpoint(CheckpointStep),
    SubWorkflow(SubWorkflowStep),
    Webhook(WebhookStep),
}

/// Executes an HTTP request and optional assertions/scripts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RequestStep {
    pub request: RequestSpec,
}

/// Executes a sandboxed Rhai script block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScriptStep {
    pub code: String,
}

/// Conditional branching step evaluating a Rhai boolean expression.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchStep {
    #[serde(rename = "if")]
    pub condition: String,
    pub then_step: String,
    #[serde(default)]
    pub else_step: Option<String>,
}

/// Bounded loop over an iterable expression or while condition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoopStep {
    #[serde(default)]
    pub over: Option<String>,
    #[serde(default)]
    pub while_expr: Option<String>,
    #[serde(default = "default_max_iterations")]
    pub max_iterations: u32,
    pub steps: Vec<Step>,
}

fn default_max_iterations() -> u32 {
    100
}

/// Concurrent fan-out step executing child steps under a [`JoinPolicy`].
///
/// When `count` is specified, spawns `count` virtual workers running `steps` in sequence
/// with optional `think_time_ms` between steps (useful for load testing).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParallelStep {
    #[serde(default)]
    pub join: JoinPolicy,
    #[serde(default)]
    pub count: Option<u32>,
    #[serde(default)]
    pub think_time_ms: Option<u64>,
    pub steps: Vec<Step>,
}

/// Persists a deterministic context snapshot mid-workflow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CheckpointStep {
    #[serde(default)]
    pub label: Option<String>,
}

/// Invokes a nested [`Workflow`] with evaluated input bindings (bounded recursion depth).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubWorkflowStep {
    pub workflow: Box<Workflow>,
    #[serde(default)]
    pub inputs: IndexMap<String, String>,
}

/// Pauses workflow execution until an external HTTP callback hits `/hooks/{run_id}/{step_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookStep {
    #[serde(default = "default_webhook_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_webhook_timeout_ms() -> u64 {
    30_000
}

/// Fixed duration pause step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelayStep {
    pub duration_ms: u64,
}

/// Polls an HTTP request until a Rhai condition expression becomes true or timeout expires.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitForStep {
    pub request: RequestSpec,
    pub until: String,
    #[serde(default = "default_poll_interval_ms")]
    pub interval_ms: u64,
    #[serde(default = "default_poll_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_poll_interval_ms() -> u64 {
    500
}

fn default_poll_timeout_ms() -> u64 {
    10_000
}

/// Standalone assertion node evaluating one or more [`Assertion`]s against current context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssertStep {
    pub assertions: Vec<Assertion>,
}

/// Directed dependency edge between two steps with an optional Rhai guard expression.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Edge {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub guard: Option<String>,
}
