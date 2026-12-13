//! Observer-pattern [`EventSink`] trait and built-in sinks.

use salt_model::RunEvent;
use std::sync::{Arc, Mutex};

/// Observer sink receiving real-time [`RunEvent`]s during execution.
pub trait EventSink: Send + Sync {
    /// Emits a single [`RunEvent`].
    fn emit(&self, event: &RunEvent);
}

/// Collects emitted [`RunEvent`]s in memory for reporting and deterministic tests.
#[derive(Default)]
pub struct VecEventSink {
    events: Mutex<Vec<RunEvent>>,
}

impl VecEventSink {
    /// Creates an empty [`VecEventSink`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a cloned snapshot of all collected events.
    pub fn events(&self) -> Vec<RunEvent> {
        self.events.lock().expect("lock events").clone()
    }
}

impl EventSink for VecEventSink {
    fn emit(&self, event: &RunEvent) {
        self.events.lock().expect("lock events").push(event.clone());
    }
}

/// Prints human-readable progress lines to `stderr` for live CLI feedback.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdoutEventSink {
    pub verbose: bool,
}

impl EventSink for StdoutEventSink {
    fn emit(&self, event: &RunEvent) {
        match event {
            RunEvent::RunStarted { target_name, .. } => {
                eprintln!("▶ Running `{target_name}`");
            }
            RunEvent::StepStarted {
                step_id, attempt, ..
            } => {
                if self.verbose || *attempt > 1 {
                    eprintln!("  • {step_id} (attempt {attempt})");
                }
            }
            RunEvent::StepCompleted {
                step_id,
                duration_ms,
                assertions,
                ..
            } => {
                let failed = assertions.iter().filter(|a| !a.passed).count();
                if failed == 0 {
                    eprintln!("  ✓ {step_id} ({duration_ms}ms)");
                } else {
                    eprintln!("  ✗ {step_id} ({duration_ms}ms, {failed} assertion(s) failed)");
                }
            }
            RunEvent::StepFailed {
                step_id,
                error,
                will_retry,
                ..
            } => {
                let suffix = if *will_retry { " (retrying)" } else { "" };
                eprintln!("  ✗ {step_id}: {error}{suffix}");
            }
            RunEvent::RunCompleted {
                status,
                duration_ms,
                ..
            } => {
                eprintln!("■ Finished with status {status:?} in {duration_ms}ms");
            }
            _ => {}
        }
    }
}

/// Fans out each [`RunEvent`] to multiple child [`EventSink`]s.
#[derive(Default)]
pub struct CompositeEventSink {
    sinks: Vec<Arc<dyn EventSink>>,
}

impl CompositeEventSink {
    /// Creates a [`CompositeEventSink`] forwarding to `sinks`.
    pub fn new(sinks: Vec<Arc<dyn EventSink>>) -> Self {
        Self { sinks }
    }
}

impl EventSink for CompositeEventSink {
    fn emit(&self, event: &RunEvent) {
        for sink in &self.sinks {
            sink.emit(event);
        }
    }
}
