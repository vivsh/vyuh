//! Mool-backed task row and write shapes.

use crate::{
    db,
    tasks::{TaskRecord, TaskRuntimeError},
};

/// Store-owned liveness evidence; clustered heartbeats retire stale incarnations.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_task_nodes")]
pub(super) struct TaskNodeRow {
    #[column(primary_key)]
    pub(super) id: uuid::Uuid,
    #[cfg_attr(feature = "mysql", column(type = "datetime(6)"))]
    pub(super) started_at: chrono::DateTime<chrono::Utc>,
    #[cfg_attr(feature = "mysql", column(type = "datetime(6)"))]
    pub(super) heartbeat_at: chrono::DateTime<chrono::Utc>,
}

/// Private persistence representation for a durable task.
///
/// Application inspection receives the read-only `TaskInfo` projection. This
/// row stores status as a stable integer representation independent of SQLx
/// derives.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_tasks")]
pub(super) struct TaskRow {
    #[column(primary_key)]
    pub(super) id: uuid::Uuid,
    pub(super) parent_id: Option<uuid::Uuid>,
    pub(super) root_id: Option<uuid::Uuid>,
    #[column(default = "0")]
    pub(super) kind: i16,
    #[column(default = "0", insertable = false, updatable = false)]
    pub(super) share_role: i16,
    #[column(type = "varchar(191)")]
    pub(super) name: String,
    #[cfg_attr(feature = "mysql", column(type = "longtext"))]
    pub(super) input: String,
    #[cfg_attr(feature = "mysql", column(type = "longtext"))]
    pub(super) state: Option<String>,
    #[cfg_attr(feature = "mysql", column(type = "longtext"))]
    pub(super) resume_input: Option<String>,
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    #[column(selectable = false, insertable = false, updatable = false)]
    #[allow(dead_code)] // Schema metadata; narrow writes live in publication.rs.
    pub(super) wait_topic: Option<Vec<u8>>,
    #[cfg_attr(feature = "mysql", column(type = "mediumtext"))]
    #[column(selectable = false, insertable = false, updatable = false)]
    pub(super) waiting_children: Option<String>,
    #[column(
        default = "0",
        selectable = false,
        insertable = false,
        updatable = false
    )]
    pub(super) remaining_completions: i32,
    pub(super) status: i16,
    #[column(default = "false")]
    pub(super) cancelled: bool,
    pub(super) attempts: i32,
    #[column(default = "0")]
    pub(super) step_attempts: i32,
    #[column(type = "varchar(64)", default = "'default'")]
    pub(super) lane_name: String,
    #[cfg_attr(feature = "mysql", column(type = "longtext"))]
    pub(super) last_result: Option<String>,
    #[column(type = "varchar(512)")]
    pub(super) idempotency_key: Option<String>,
    #[column(type = "varchar(64)")]
    pub(super) idempotency_fingerprint: Option<String>,
    pub(super) idempotency_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    #[column(default = "true", insertable = false)]
    pub(super) idempotency_held: bool,
    /// Schema-owned nullable FK; deleting a node clears only this ownership field.
    pub(super) node_id: Option<uuid::Uuid>,
    pub(super) ready_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) created_at: chrono::DateTime<chrono::Utc>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
    pub(super) completed_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Bounded eligibility evidence; probes never load payloads, results, or checkpoints.
#[derive(db::Record)]
#[table(name = "vyuh_tasks")]
pub(super) struct TaskProbeRow {
    pub(super) kind: i16,
    pub(super) cancelled: bool,
    pub(super) step_attempts: i32,
    pub(super) ready_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) created_at: chrono::DateTime<chrono::Utc>,
}

/// A future readiness hint, without fetching its task payload.
#[derive(db::Record)]
#[table(name = "vyuh_tasks")]
pub(super) struct TaskReadyRow {
    pub(super) ready_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Candidate-only projection; ordinary reads neither select nor decode join metadata.
#[derive(db::Record)]
pub(super) struct TaskClaimRow {
    #[column(flatten)]
    row: TaskRow,
    waiting_children: Option<String>,
    remaining_completions: i32,
}

impl From<TaskClaimRow> for TaskRow {
    fn from(claim: TaskClaimRow) -> Self {
        Self {
            waiting_children: claim.waiting_children,
            remaining_completions: claim.remaining_completions,
            ..claim.row
        }
    }
}

impl From<TaskRecord> for TaskRow {
    fn from(record: TaskRecord) -> Self {
        Self {
            id: record.id.into_uuid(),
            parent_id: record.parent_id.map(crate::tasks::TaskId::into_uuid),
            root_id: record.root_id.map(crate::tasks::TaskId::into_uuid),
            kind: record.kind.as_i16(),
            share_role: record.share_role as i16,
            name: record.name,
            input: record.input,
            state: record.state,
            resume_input: record.resume_input,
            #[cfg(any(feature = "postgres", feature = "sqlite"))]
            wait_topic: None,
            waiting_children: None,
            remaining_completions: 0,
            status: record.status.as_i16(),
            cancelled: record.cancelled,
            attempts: record.attempts,
            step_attempts: record.step_attempts,
            lane_name: record.lane,
            last_result: record.last_result,
            idempotency_key: record.idempotency_key,
            idempotency_fingerprint: record.idempotency_fingerprint,
            idempotency_expires_at: record.idempotency_expires_at,
            #[cfg(any(feature = "postgres", feature = "sqlite"))]
            idempotency_held: matches!(
                record.share_role,
                crate::tasks::models::ShareRole::Unshared
                    | crate::tasks::models::ShareRole::Publisher
            ),
            node_id: record.node_id,
            ready_at: record.ready_at,
            created_at: record.created_at,
            updated_at: record.updated_at,
            completed_at: record.completed_at,
        }
    }
}

impl TryFrom<TaskRow> for TaskRecord {
    type Error = TaskRuntimeError;

    fn try_from(row: TaskRow) -> Result<Self, Self::Error> {
        Ok(Self {
            from_select: row.remaining_completions == crate::tasks::store::select::TAG,
            id: crate::tasks::TaskId::new(row.id),
            parent_id: row.parent_id.map(crate::tasks::TaskId::new),
            root_id: row.root_id.map(crate::tasks::TaskId::new),
            kind: crate::tasks::TaskKind::from_i16(row.kind)?,
            share_role: crate::tasks::models::ShareRole::from_i16(row.share_role)?,
            name: row.name,
            input: row.input,
            state: row.state,
            resume_input: row.resume_input,
            status: crate::tasks::TaskStatus::from_i16(row.status)?,
            cancelled: row.cancelled,
            attempts: row.attempts,
            step_attempts: row.step_attempts,
            lane: row.lane_name,
            last_result: row.last_result,
            idempotency_key: row.idempotency_key,
            idempotency_fingerprint: row.idempotency_fingerprint,
            idempotency_expires_at: row.idempotency_expires_at,
            node_id: row.node_id,
            ready_at: row.ready_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            completed_at: row.completed_at,
        })
    }
}

/// Current owner of one task-handler-scoped idempotency key.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_task_idempotency")]
pub(super) struct TaskIdempotencyRow {
    #[column(primary_key)]
    pub(super) id: uuid::Uuid,
    #[column(type = "varchar(191)")]
    pub(super) task_name: String,
    #[column(type = "varchar(512)")]
    pub(super) key_value: String,
    #[column(type = "varchar(64)")]
    pub(super) fingerprint: String,
    pub(super) task_id: uuid::Uuid,
    pub(super) expires_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) created_at: chrono::DateTime<chrono::Utc>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Durable token bucket for one globally rate-limited lane.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_task_lane_rates")]
pub(super) struct TaskRateRow {
    #[column(primary_key)]
    pub(super) id: uuid::Uuid,
    #[column(type = "varchar(64)")]
    pub(super) lane_name: String,
    pub(super) tokens_micros: i64,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Durable ownership and lifecycle state for one opt-in task lane.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_task_lane_locks")]
pub(super) struct TaskLaneLockRow {
    #[column(primary_key, type = "varchar(64)")]
    pub(super) lane_name: String,
    #[column(type = "varchar(191)")]
    pub(super) owner_id: Option<String>,
    #[column(type = "varchar(64)")]
    pub(super) owner_token: Option<String>,
    pub(super) leased_until: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) phase: i16,
    pub(super) flushing: bool,
    pub(super) empty_since: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) generation: i64,
    pub(super) hook_retry_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) last_hook_error: Option<String>,
    pub(super) created_at: chrono::DateTime<chrono::Utc>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Mutable fields written while the lane-lock row is exclusively held.
#[derive(Debug, Clone, db::Record)]
#[table(name = "vyuh_task_lane_locks")]
pub(super) struct TaskLaneLockPatch {
    pub(super) owner_id: Option<String>,
    pub(super) owner_token: Option<String>,
    pub(super) leased_until: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) phase: i16,
    pub(super) flushing: bool,
    pub(super) empty_since: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) generation: i64,
    pub(super) hook_retry_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) last_hook_error: Option<String>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// One durable cursor for a task-targeted cron or periodic emitter.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_schedules")]
pub(super) struct TaskScheduleRow {
    #[column(primary_key, type = "varchar(191)")]
    pub(super) name: String,
    pub(super) last_submitted_at: chrono::DateTime<chrono::Utc>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Mutable durable schedule cursor fields.
#[derive(Debug, Clone, db::Record)]
#[table(name = "vyuh_schedules")]
pub(super) struct TaskSchedulePatch {
    pub(super) last_submitted_at: chrono::DateTime<chrono::Utc>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Mutable rate-bucket reservation fields.
#[derive(Debug, Clone, db::Record)]
#[table(name = "vyuh_task_lane_rates")]
pub(super) struct RatePatch {
    pub(super) tokens_micros: i64,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}

/// Mutable idempotency retention fields.
#[cfg(feature = "mysql")]
#[derive(Debug, Clone, db::Record)]
#[table(name = "vyuh_task_idempotency")]
pub(super) struct IdempotencyExpiryPatch {
    pub(super) expires_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) updated_at: chrono::DateTime<chrono::Utc>,
}
