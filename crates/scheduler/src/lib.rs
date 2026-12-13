//! Periodic schedule dispatcher (`salt-scheduler`) pushing due [`RunJob`]s to a [`RunQueue`].

use chrono::{DateTime, Duration, Utc};
use indexmap::IndexMap;
use salt_error::Result;
use salt_worker::{RunJob, RunQueue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

/// Declarative recurring schedule for a Collection or Workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleSpec {
    pub id: String,
    pub workspace_id: String,
    pub yaml: String,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub inputs: IndexMap<String, Value>,
    pub interval_secs: u64,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_enabled() -> bool {
    true
}

/// Evaluates [`ScheduleSpec`]s and enqueues due [`RunJob`]s into a [`RunQueue`].
pub struct Scheduler<Q: RunQueue> {
    queue: Arc<Q>,
    schedules: Vec<ScheduleSpec>,
    last_run: HashMap<String, DateTime<Utc>>,
}

impl<Q: RunQueue> Scheduler<Q> {
    /// Creates a new [`Scheduler`] dispatching to `queue`.
    pub fn new(queue: Arc<Q>) -> Self {
        Self {
            queue,
            schedules: Vec::new(),
            last_run: HashMap::new(),
        }
    }

    /// Registers a [`ScheduleSpec`].
    pub fn add_schedule(&mut self, spec: ScheduleSpec) {
        self.schedules.push(spec);
    }

    /// Evaluates all enabled schedules at `now` and enqueues due jobs.
    pub async fn tick(&mut self, now: DateTime<Utc>) -> Result<usize> {
        let mut enqueued = 0;
        for sched in &self.schedules {
            if !sched.enabled {
                continue;
            }
            let due = match self.last_run.get(&sched.id) {
                None => true,
                Some(prev) => {
                    now.signed_duration_since(*prev)
                        >= Duration::seconds(sched.interval_secs as i64)
                }
            };
            if due {
                let mut job = RunJob::new(&sched.workspace_id, &sched.yaml);
                job.env = sched.env.clone();
                job.inputs = sched.inputs.clone();
                if self.queue.enqueue(job).await? {
                    self.last_run.insert(sched.id.clone(), now);
                    enqueued += 1;
                }
            }
        }
        Ok(enqueued)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use salt_worker::InMemoryRunQueue;

    #[tokio::test]
    async fn scheduler_dispatches_due_and_enabled_schedules() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut sched = Scheduler::new(queue.clone());

        sched.add_schedule(ScheduleSpec {
            id: "s1".into(),
            workspace_id: "ws1".into(),
            yaml: "kind: Collection\nname: A\nrequests: []".into(),
            env: None,
            inputs: IndexMap::new(),
            interval_secs: 60,
            enabled: true,
        });
        sched.add_schedule(ScheduleSpec {
            id: "s2".into(),
            workspace_id: "ws1".into(),
            yaml: "kind: Collection\nname: B\nrequests: []".into(),
            env: None,
            inputs: IndexMap::new(),
            interval_secs: 60,
            enabled: false,
        });

        let t0 = Utc::now();
        assert_eq!(sched.tick(t0).await.unwrap(), 1);
        // Not due yet at t0 + 30s
        assert_eq!(sched.tick(t0 + Duration::seconds(30)).await.unwrap(), 0);
        // Due again at t0 + 60s
        assert_eq!(sched.tick(t0 + Duration::seconds(60)).await.unwrap(), 1);
    }
}
