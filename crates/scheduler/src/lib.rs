//! Periodic schedule dispatcher (`salt-scheduler`) pushing due [`RunJob`]s to a [`RunQueue`].
//!
//! A [`ScheduleSpec`] may specify either a fixed `interval_secs` tick or a standard
//! cron expression via `cron`. Cron takes precedence when both are present.

use chrono::{DateTime, Duration, Utc};
use cron::Schedule as CronSchedule;
use indexmap::IndexMap;
use salt_error::{Result, SaltError};
use salt_worker::{RunJob, RunQueue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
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
    /// Fixed interval between runs. Ignored when [`Self::cron`] is set.
    #[serde(default)]
    pub interval_secs: u64,
    /// Standard cron expression (`sec min hour day mon dow year` via the `cron` crate).
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

fn default_enabled() -> bool {
    true
}

impl ScheduleSpec {
    /// Pre-validates the cron expression, returning a [`SaltError`] on parse failure.
    pub fn validate(&self) -> Result<()> {
        if let Some(expr) = &self.cron {
            CronSchedule::from_str(expr).map_err(|e| {
                SaltError::validation(format!(
                    "invalid cron `{expr}` in schedule `{}`: {e}",
                    self.id
                ))
            })?;
        } else if self.interval_secs == 0 {
            return Err(SaltError::validation(format!(
                "schedule `{}` must set either `cron` or a non-zero `interval_secs`",
                self.id
            )));
        }
        Ok(())
    }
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

    /// Registers a [`ScheduleSpec`], validating its cron expression up-front.
    pub fn add_schedule(&mut self, spec: ScheduleSpec) -> Result<()> {
        spec.validate()?;
        self.schedules.push(spec);
        Ok(())
    }

    /// Returns the next scheduled firing time at or after `after` for `spec`, if any.
    fn next_fire_after(spec: &ScheduleSpec, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if let Some(expr) = &spec.cron {
            let sched = CronSchedule::from_str(expr).ok()?;
            sched.after(&after).next()
        } else {
            Some(after + Duration::seconds(spec.interval_secs as i64))
        }
    }

    /// Returns `true` when `spec` is due at `now` given the last-fire bookkeeping.
    fn is_due(&self, spec: &ScheduleSpec, now: DateTime<Utc>) -> bool {
        match self.last_run.get(&spec.id) {
            None => {
                if spec.cron.is_some() {
                    // For cron schedules, fire on the first tick after the schedule was
                    // registered. The epoch sentinel keeps this deterministic across
                    // process restarts when combined with persisted `last_run` state.
                    Self::next_fire_after(spec, DateTime::<Utc>::from_timestamp(0, 0).unwrap())
                        .map(|next| next <= now)
                        .unwrap_or(false)
                } else {
                    true
                }
            }
            Some(prev) => Self::next_fire_after(spec, *prev)
                .map(|next| next <= now)
                .unwrap_or(false),
        }
    }

    /// Evaluates all enabled schedules at `now` and enqueues due jobs.
    pub async fn tick(&mut self, now: DateTime<Utc>) -> Result<usize> {
        let mut enqueued = 0;
        let specs = self.schedules.clone();
        for sched in &specs {
            if !sched.enabled {
                continue;
            }
            if self.is_due(sched, now) {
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

    fn interval_spec(id: &str, enabled: bool, secs: u64) -> ScheduleSpec {
        ScheduleSpec {
            id: id.into(),
            workspace_id: "ws1".into(),
            yaml: format!("kind: Collection\nname: {id}\nrequests: []"),
            env: None,
            inputs: IndexMap::new(),
            interval_secs: secs,
            cron: None,
            enabled,
        }
    }

    #[tokio::test]
    async fn scheduler_dispatches_due_and_enabled_schedules() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut sched = Scheduler::new(queue.clone());

        sched.add_schedule(interval_spec("s1", true, 60)).unwrap();
        sched.add_schedule(interval_spec("s2", false, 60)).unwrap();

        let t0 = Utc::now();
        assert_eq!(sched.tick(t0).await.unwrap(), 1);
        // Not due yet at t0 + 30s
        assert_eq!(sched.tick(t0 + Duration::seconds(30)).await.unwrap(), 0);
        // Due again at t0 + 60s
        assert_eq!(sched.tick(t0 + Duration::seconds(60)).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn cron_schedule_fires_on_matching_minute() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut sched = Scheduler::new(queue.clone());

        // Every minute at second 0.
        sched
            .add_schedule(ScheduleSpec {
                id: "every_minute".into(),
                workspace_id: "ws1".into(),
                yaml: "kind: Collection\nname: X\nrequests: []".into(),
                env: None,
                inputs: IndexMap::new(),
                interval_secs: 0,
                cron: Some("0 * * * * * *".into()),
                enabled: true,
            })
            .unwrap();

        // 2026-01-01 00:00:30 — before the next tick at 00:01:00.
        let before = DateTime::parse_from_rfc3339("2026-01-01T00:00:30Z")
            .unwrap()
            .with_timezone(&Utc);
        // At the first tick (after epoch), the next minute boundary has already passed,
        // so the schedule is due.
        assert_eq!(sched.tick(before).await.unwrap(), 1);

        // Still before the next minute boundary.
        assert_eq!(sched.tick(before).await.unwrap(), 0);

        let after = DateTime::parse_from_rfc3339("2026-01-01T00:01:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(sched.tick(after).await.unwrap(), 1);
    }

    #[test]
    fn invalid_cron_is_rejected_at_registration() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut sched = Scheduler::new(queue);
        let err = sched
            .add_schedule(ScheduleSpec {
                id: "bad".into(),
                workspace_id: "ws1".into(),
                yaml: "kind: Collection\nname: X\nrequests: []".into(),
                env: None,
                inputs: IndexMap::new(),
                interval_secs: 0,
                cron: Some("not a cron".into()),
                enabled: true,
            })
            .unwrap_err();
        assert!(format!("{err}").to_lowercase().contains("cron"));
    }

    #[test]
    fn zero_interval_without_cron_is_rejected() {
        let queue = Arc::new(InMemoryRunQueue::new());
        let mut sched = Scheduler::new(queue);
        let err = sched.add_schedule(interval_spec("z", true, 0)).unwrap_err();
        assert!(format!("{err}").contains("`cron`"));
    }
}
