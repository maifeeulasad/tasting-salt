//! Observer-pattern [`EventSink`] trait and built-in sinks.

use salt_core::SecretRedactor;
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

/// Decorator [`EventSink`] that scrubs registered secrets from [`RunEvent`]s before forwarding.
pub struct RedactingEventSink {
    inner: Arc<dyn EventSink>,
    redactor: Arc<SecretRedactor>,
}

impl RedactingEventSink {
    /// Wraps `inner` with secret redaction backed by `redactor`.
    pub fn new(inner: Arc<dyn EventSink>, redactor: Arc<SecretRedactor>) -> Self {
        Self { inner, redactor }
    }
}

impl EventSink for RedactingEventSink {
    fn emit(&self, event: &RunEvent) {
        let mut cloned = event.clone();
        match &mut cloned {
            RunEvent::StepCompleted { output, .. } => {
                self.redactor.redact_json(output);
            }
            RunEvent::StepFailed { error, .. } => {
                *error = self.redactor.redact_str(error);
            }
            RunEvent::RunCompleted { outputs, .. } => {
                for (_, val) in outputs.iter_mut() {
                    self.redactor.redact_json(val);
                }
            }
            _ => {}
        }
        self.inner.emit(&cloned);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use salt_model::{RunId, SecretString};
    use serde_json::json;

    #[test]
    fn redacting_event_sink_scrubs_outputs_and_errors() {
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(&SecretString::new("top_secret_token"));

        let vec_sink = Arc::new(VecEventSink::new());
        let sink = RedactingEventSink::new(vec_sink.clone(), redactor);

        sink.emit(&RunEvent::StepCompleted {
            run_id: RunId::new(),
            step_id: "s1".into(),
            duration_ms: 10,
            output: json!({"auth": "Bearer top_secret_token"}),
            assertions: vec![],
            timestamp: Utc::now(),
        });
        sink.emit(&RunEvent::StepFailed {
            run_id: RunId::new(),
            step_id: "s2".into(),
            error: "failed with top_secret_token".into(),
            will_retry: false,
            timestamp: Utc::now(),
        });

        let events = vec_sink.events();
        match &events[0] {
            RunEvent::StepCompleted { output, .. } => {
                assert_eq!(output["auth"], "Bearer [REDACTED]");
            }
            _ => panic!("expected StepCompleted"),
        }
        match &events[1] {
            RunEvent::StepFailed { error, .. } => {
                assert_eq!(error, "failed with [REDACTED]");
            }
            _ => panic!("expected StepFailed"),
        }
    }
}
