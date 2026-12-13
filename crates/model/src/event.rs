//! Event-sourced run events, folded run state, and execution result summaries.

use crate::{AssertionOutcome, RawResponse};
use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ulid::Ulid;

/// Unique run identifier backed by a lexicographically sortable ULID.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RunId(pub String);

impl RunId {
    /// Generates a fresh monotonic ULID-based [`RunId`].
    pub fn new() -> Self {
        Self(Ulid::new().to_string())
    }
}

impl Default for RunId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for RunId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Lifecycle status of a workflow or collection run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    #[default]
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
}

/// Append-only domain events emitted during execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunEvent {
    RunStarted {
        run_id: RunId,
        target_name: String,
        timestamp: DateTime<Utc>,
    },
    StepStarted {
        run_id: RunId,
        step_id: String,
        attempt: u32,
        timestamp: DateTime<Utc>,
    },
    StepCompleted {
        run_id: RunId,
        step_id: String,
        duration_ms: u64,
        output: Value,
        assertions: Vec<AssertionOutcome>,
        timestamp: DateTime<Utc>,
    },
    StepFailed {
        run_id: RunId,
        step_id: String,
        error: String,
        will_retry: bool,
        timestamp: DateTime<Utc>,
    },
    CheckpointReached {
        run_id: RunId,
        step_id: String,
        label: Option<String>,
        snapshot: Value,
        timestamp: DateTime<Utc>,
    },
    RunCompleted {
        run_id: RunId,
        status: RunStatus,
        outputs: IndexMap<String, Value>,
        duration_ms: u64,
        timestamp: DateTime<Utc>,
    },
}

/// Per-step execution summary stored in [`RunState`] and [`RunResult`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepResult {
    pub step_id: String,
    pub passed: bool,
    pub attempts: u32,
    pub duration_ms: u64,
    pub output: Value,
    pub assertions: Vec<AssertionOutcome>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub response: Option<RawResponse>,
}

/// Materialized run state obtained by folding an ordered slice of [`RunEvent`]s.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct RunState {
    pub run_id: Option<RunId>,
    pub target_name: Option<String>,
    pub status: RunStatus,
    pub step_attempts: IndexMap<String, u32>,
    pub completed_steps: IndexMap<String, Value>,
    pub failed_steps: IndexMap<String, String>,
    pub outputs: IndexMap<String, Value>,
    pub total_duration_ms: u64,
}

impl RunState {
    /// Folds an ordered event stream into a deterministic [`RunState`] snapshot.
    pub fn fold(events: &[RunEvent]) -> Self {
        let mut state = Self::default();
        for event in events {
            state.apply(event);
        }
        state
    }

    /// Applies a single [`RunEvent`] to mutate this state in place.
    pub fn apply(&mut self, event: &RunEvent) {
        match event {
            RunEvent::RunStarted {
                run_id,
                target_name,
                ..
            } => {
                self.run_id = Some(run_id.clone());
                self.target_name = Some(target_name.clone());
                self.status = RunStatus::Running;
            }
            RunEvent::StepStarted {
                step_id, attempt, ..
            } => {
                self.step_attempts.insert(step_id.clone(), *attempt);
            }
            RunEvent::StepCompleted {
                step_id, output, ..
            } => {
                self.completed_steps.insert(step_id.clone(), output.clone());
                self.failed_steps.shift_remove(step_id);
            }
            RunEvent::StepFailed {
                step_id,
                error,
                will_retry,
                ..
            } => {
                if !*will_retry {
                    self.failed_steps.insert(step_id.clone(), error.clone());
                }
            }
            RunEvent::CheckpointReached { .. } => {}
            RunEvent::RunCompleted {
                status,
                outputs,
                duration_ms,
                ..
            } => {
                self.status = *status;
                self.outputs = outputs.clone();
                self.total_duration_ms = *duration_ms;
            }
        }
    }
}

/// Final structured report returned by `Runner` and `WorkflowExecutor`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunResult {
    pub run_id: RunId,
    pub target_name: String,
    pub status: RunStatus,
    pub duration_ms: u64,
    pub steps: Vec<StepResult>,
    pub outputs: IndexMap<String, Value>,
    pub events: Vec<RunEvent>,
}

impl RunResult {
    /// Returns `true` if the run succeeded and all steps passed.
    pub fn is_success(&self) -> bool {
        self.status == RunStatus::Succeeded && self.steps.iter().all(|s| s.passed)
    }
}
