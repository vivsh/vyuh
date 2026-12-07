//! Store-owned shared Work identity and terminal subscriber transitions.

use crate::tasks::{TaskId, TaskRecord, TaskRuntimeError, TaskStatus, models::ShareRole};
use chrono::{DateTime, Utc};

pub(crate) const PAGE_SIZE: usize = 32;
pub(crate) const DRAIN_NAME: &str = "vyuh.shared-drain";
pub(crate) const PUBLISH_WEIGHT: usize = 1 + 2 * PAGE_SIZE;

/// Maximum number of full publisher fan-outs accepted by one commit transaction.
pub(crate) fn publisher_limit(batch: usize, max_children: usize) -> usize {
    batch
        .max(max_children.saturating_add(1))
        .max(PUBLISH_WEIGHT)
        / PUBLISH_WEIGHT
}
// Keep the transaction budget independent of the page-size policy.
pub(crate) const FLUSH_FANOUT_BYTES: usize = 2 * 1024 * 1024;

/// Estimates subscriber result copies without loading subscribers or re-encoding outcomes.
pub(super) fn fanout_bytes(outcome: &crate::tasks::TaskOutcome) -> usize {
    use crate::tasks::TaskOutcome;

    // Allow for short framework failures (including cancellations), the task ID,
    // and JSON escaping if a handler failure or an exhausted retry is published.
    const DIAGNOSTIC_BYTES: usize = 256;
    let bytes = match outcome {
        TaskOutcome::CompleteWith { output } => {
            output.len().saturating_add(7).max(DIAGNOSTIC_BYTES)
        }
        TaskOutcome::Fail { error } | TaskOutcome::Retry { error } => error
            .len()
            .saturating_mul(6)
            .saturating_add(DIAGNOSTIC_BYTES),
        _ => DIAGNOSTIC_BYTES,
    };
    (PAGE_SIZE.saturating_mul(bytes)).min(FLUSH_FANOUT_BYTES)
}

/// Only opted-in page producers reserve additional flush capacity.
pub(crate) fn estimate(role: ShareRole, outcome: &crate::tasks::TaskOutcome) -> Option<usize> {
    match role {
        ShareRole::Publisher => Some(fanout_bytes(outcome)),
        ShareRole::Drainer => Some(FLUSH_FANOUT_BYTES),
        _ => None,
    }
}

/// Public topics reject NUL, and a task UUID identifies one generation of a key.
pub(super) fn topic(id: TaskId) -> Vec<u8> {
    let mut topic = Vec::with_capacity(17);
    topic.push(0);
    topic.extend_from_slice(id.into_uuid().as_bytes());
    topic
}

pub(crate) fn page_size(bytes: usize) -> usize {
    (FLUSH_FANOUT_BYTES / bytes.max(1)).clamp(1, PAGE_SIZE)
}

/// Creates the sole continuation for this publisher generation, without inheriting lineage or ownership.
pub(crate) fn drainer(publisher: TaskId, lane: String, now: DateTime<Utc>) -> TaskRecord {
    TaskRecord {
        id: TaskId::new(uuid::Uuid::now_v7()),
        from_select: false,
        share_role: ShareRole::Drainer,
        name: DRAIN_NAME.into(),
        kind: crate::tasks::TaskKind::Work,
        input: format!("\"{publisher}\""),
        lane,
        status: TaskStatus::Pending,
        parent_id: None,
        root_id: None,
        state: None,
        resume_input: None,
        last_result: None,
        cancelled: false,
        attempts: 0,
        step_attempts: 0,
        idempotency_key: None,
        idempotency_fingerprint: None,
        idempotency_expires_at: None,
        node_id: None,
        ready_at: Some(now),
        created_at: now,
        updated_at: now,
        completed_at: None,
    }
}

/// Operation-local grouping of late waits. Each overflow group uses its own drainer's UUID
/// as its topic, so concurrent submissions cannot strand waits behind a finished drainer.
#[derive(Default)]
pub(super) struct LateGroups(std::collections::HashMap<TaskId, TaskRecord>);

impl LateGroups {
    pub(super) fn drainers(
        self,
        topics: impl Iterator<Item = impl AsRef<[u8]>>,
    ) -> Vec<TaskRecord> {
        if self.0.is_empty() {
            return Vec::new();
        }
        let live: std::collections::HashSet<_> = topics
            .filter_map(|key| {
                let key = key.as_ref();
                (key.first() == Some(&0))
                    .then(|| uuid::Uuid::from_slice(key.get(1..)?).ok())
                    .flatten()
            })
            .collect();
        self.0
            .into_values()
            .filter(|d| live.contains(&d.id.into_uuid()))
            .collect()
    }
}

/// Old drainers store the publisher UUID. A late cohort stores [publisher] and
/// consumes its own private UUID topic instead of competing for the original one.
pub(super) fn source(input: &str, drainer: TaskId) -> Result<(TaskId, TaskId), TaskRuntimeError> {
    if input.starts_with('[') {
        let [publisher] = serde_json::from_str::<[TaskId; 1]>(input)?;
        Ok((publisher, drainer))
    } else {
        let publisher = serde_json::from_str(input)?;
        Ok((publisher, publisher))
    }
}

/// Counts only logical subscriber copies; one oversized message can progress alone.
pub(super) fn take_page(used: &mut usize, bytes: usize, count: usize) -> usize {
    let n = if *used == 0 {
        page_size(bytes)
    } else {
        PAGE_SIZE.min(FLUSH_FANOUT_BYTES.saturating_sub(*used) / bytes.max(1))
    }
    .min(count);
    *used = used.saturating_add(n.saturating_mul(bytes));
    n
}

/// Copies the retained result within budget or records a durable private wait.
pub(super) fn subscribe(
    record: &mut TaskRecord,
    owner: &TaskRecord,
    used: &mut usize,
    late: &mut LateGroups,
    now: DateTime<Utc>,
) -> Result<Option<Vec<u8>>, TaskRuntimeError> {
    record.share_role = ShareRole::Subscriber;
    record.ready_at = None;
    if let Some(result) =
        super::transitions::terminal_result(owner.status, owner.last_result.as_deref())?
    {
        if take_page(used, result.len(), 1) == 0 {
            let drainer = late.0.entry(owner.id).or_insert_with(|| {
                let mut d = drainer(owner.id, owner.lane.clone(), now);
                d.input = format!("[{}]", d.input);
                d
            });
            record.status = TaskStatus::Suspended;
            return Ok(Some(topic(drainer.id)));
        }
        complete(record, owner.status, result, now);
        Ok(None)
    } else {
        record.status = TaskStatus::Suspended;
        Ok(Some(topic(owner.id)))
    }
}

pub(super) fn complete(
    record: &mut TaskRecord,
    status: TaskStatus,
    result: &str,
    now: DateTime<Utc>,
) {
    record.status = status;
    record.last_result = Some(result.to_owned());
    record.updated_at = now;
    record.completed_at = Some(now);
}
