//! Shared task-store turn contract and bounded outcome policy.

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use crate::tasks::{
    IdempotencyRetention, TaskFilter, TaskId, TaskLane, TaskLaneConf, TaskReceipt, TaskRuntimeError,
};

use super::{LaneOwnerPoll, LaneOwnerRequest, TaskOutcome, TaskRecord, TaskWrite};

/// Preserves acknowledgement evidence without publishing an uncommitted response.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreFailure<T> {
    #[error("{0}")]
    BeforeCommit(#[source] TaskRuntimeError),
    #[error("{error}")]
    CommitUnknown {
        #[source]
        error: TaskRuntimeError,
        prepared: T,
    },
}

#[cfg(test)]
#[path = "tests/errors.rs"]
mod errors;
#[cfg(test)]
pub(crate) use errors::TestError;

impl<T, E> From<E> for StoreFailure<T>
where
    TaskRuntimeError: From<E>,
{
    fn from(error: E) -> Self {
        Self::BeforeCommit(TaskRuntimeError::from(error))
    }
}

impl<T> StoreFailure<T> {
    /// Changes response erasure without dropping unknown-commit evidence.
    pub(crate) fn map<U>(self, convert: impl FnOnce(T) -> U) -> StoreFailure<U> {
        match self {
            Self::BeforeCommit(error) => StoreFailure::BeforeCommit(error),
            Self::CommitUnknown { error, prepared } => StoreFailure::CommitUnknown {
                error,
                prepared: convert(prepared),
            },
        }
    }

    /// A failed recovery must retain the evidence from its original transaction.
    pub(crate) fn retain(self, original: T) -> Self {
        match self {
            Self::BeforeCommit(error) => Self::CommitUnknown {
                error,
                prepared: original,
            },
            Self::CommitUnknown { error, .. } => Self::CommitUnknown {
                error,
                prepared: original,
            },
        }
    }
}

/// Keeps retained recovery wake evidence bounded to distinct configured lanes.
pub(crate) fn merge_wakes(
    target: &mut Vec<TaskLane>,
    incoming: impl IntoIterator<Item = TaskLane>,
) {
    for lane in incoming {
        if !target.contains(&lane) {
            target.push(lane);
        }
    }
}

/// Accepts only ownership evidence from the original request or its prepared response.
pub(crate) fn recovery_token(claim: &LaneClaim, prepared: &TaskPoll, token: Option<&str>) -> bool {
    let Some(token) = token else { return false };
    claim
        .owner
        .as_ref()
        .and_then(|owner| owner.token.as_deref())
        == Some(token)
        || prepared.lanes.iter().any(|lane| {
            lane.lane == claim.lane
                && lane.owner.as_ref().and_then(|owner| owner.token.as_deref()) == Some(token)
        })
}

/// One lane's available claim capacity for the current scheduling turn.
#[derive(Debug, Clone)]
pub struct LaneClaim {
    /// Named lane to claim.
    pub lane: TaskLane,
    /// Maximum candidate rows requested for this lane.
    pub limit: usize,
    /// Current durable owner token and local lifecycle evidence for locked lanes.
    pub owner: Option<LaneOwnerRequest>,
}

/// Claimed work and saturation evidence for one lane.
#[derive(Debug, Clone)]
pub struct LanePoll {
    /// Lane represented by this result.
    pub lane: TaskLane,
    /// Rows successfully claimed for the requesting runner.
    pub tasks: Vec<TaskRecord>,
    /// Number of abandoned running rows reclaimed from a retired node.
    pub reclaimed: usize,
    /// Whether the candidate query filled its requested limit.
    pub saturated: bool,
    /// This lane's next effective store-relative readiness deadline.
    pub next_wake_in: Option<Duration>,
    /// Durable ownership result for a locked lane.
    pub owner: Option<LaneOwnerPoll>,
}

/// One per-lane store poll and its earliest useful future wake.
#[derive(Debug, Clone)]
pub struct TaskPoll {
    /// Lanes made ready by claim-side terminal transitions.
    pub wake_lanes: Vec<TaskLane>,
    /// Per-lane claim results in scheduling order.
    pub lanes: Vec<LanePoll>,
}

/// Acknowledgement of one atomic batch of outcomes and cancellations.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct CommitResult {
    /// Lanes made eligible by committed workflow transitions.
    pub wake_lanes: Vec<TaskLane>,
    /// Stale outputs and missing/already-terminal cancellation targets; none were mutated.
    pub rejected: Vec<TaskId>,
    /// Authoritative snapshots returned by acknowledged transitions and direct admission.
    pub tasks: Vec<Arc<TaskRecord>>,
}

#[cfg(test)]
impl TaskPoll {
    /// Creates an empty poll with no known future task deadline.
    pub fn empty() -> Self {
        Self {
            lanes: Vec::new(),
            wake_lanes: Vec::new(),
        }
    }
}

/// Operation-local commit authority: a fenced execution output or explicit cancellation.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum TaskCommit {
    /// An execution output requires its original node, attempt and lane fencing.
    Outcome {
        /// Hints that this fenced execution must reconcile an open select.
        from_select: bool,
        /// Immutable admission hint; the store verifies authoritative role before publishing.
        fanout_bytes: Option<usize>,
        /// Node which owns the claimed execution.
        node_id: uuid::Uuid,
        /// Lifetime attempt identifying the immutable claimed execution.
        attempts: i32,
        /// Persisted task receiving the lifecycle outcome.
        task_id: TaskId,
        /// Lane whose newly available capacity should be polled after commit.
        lane: TaskLane,
        /// Handler lifecycle outcome, including any serialized result or checkpoint.
        outcome: TaskOutcome,
        /// Fencing token required when the task belongs to a locked lane.
        owner_token: Option<String>,
    },
    /// An explicit cancellation may terminally fail any nonterminal task.
    Cancel {
        /// Task to cancel without claiming execution ownership.
        task_id: TaskId,
    },
}

impl TaskCommit {
    pub(crate) fn from_select(&self) -> bool {
        matches!(
            self,
            Self::Outcome {
                from_select: true,
                ..
            }
        )
    }
    pub(crate) fn task_id(&self) -> TaskId {
        match self {
            Self::Outcome { task_id, .. } | Self::Cancel { task_id } => *task_id,
        }
    }

    pub(crate) fn lane(&self) -> Option<TaskLane> {
        match self {
            Self::Outcome { lane, .. } => Some(*lane),
            Self::Cancel { .. } => None,
        }
    }

    #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
    pub(crate) fn node_id(&self) -> Option<uuid::Uuid> {
        match self {
            Self::Outcome { node_id, .. } => Some(*node_id),
            Self::Cancel { .. } => None,
        }
    }

    pub(crate) fn outcome(&self) -> Option<&TaskOutcome> {
        match self {
            Self::Outcome { outcome, .. } => Some(outcome),
            Self::Cancel { .. } => None,
        }
    }

    #[cfg(all(test, feature = "sqlite"))]
    pub(crate) fn attempts(&self) -> Option<i32> {
        match self {
            Self::Outcome { attempts, .. } => Some(*attempts),
            Self::Cancel { .. } => None,
        }
    }

    pub(crate) fn is_cancel(&self) -> bool {
        matches!(self, Self::Cancel { .. })
    }

    /// Checks authoritative execution evidence; cancellation has no execution-owner requirement.
    pub(crate) fn accepts(
        &self,
        status: crate::tasks::TaskStatus,
        node: Option<uuid::Uuid>,
        attempt: i32,
    ) -> bool {
        use crate::tasks::TaskStatus;
        match self {
            Self::Cancel { .. } => matches!(
                status,
                TaskStatus::Pending | TaskStatus::Running | TaskStatus::Suspended
            ),
            Self::Outcome {
                node_id, attempts, ..
            } => status == TaskStatus::Running && node == Some(*node_id) && attempt == *attempts,
        }
    }

    /// Returns expanded work and estimated subscriber result bytes for flush admission.
    pub(crate) fn flush_cost(&self) -> (usize, usize) {
        match self {
            Self::Outcome {
                fanout_bytes: Some(bytes),
                ..
            } => (super::sharing::PUBLISH_WEIGHT, *bytes),
            Self::Outcome {
                outcome,
                from_select,
                ..
            } => {
                let old = if *from_select {
                    2 * super::select::LIMIT
                } else {
                    0
                };
                (super::transitions::weight(outcome).saturating_add(old), 0)
            }
            Self::Cancel { .. } => (1, 0),
        }
    }

    pub(crate) fn has_fanout(&self) -> bool {
        matches!(
            self,
            Self::Outcome {
                fanout_bytes: Some(_),
                ..
            }
        )
    }
}

/// Runtime policy resolved before a task store starts serving workers.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct TaskStoreConf {
    /// Maximum serialized message bytes for this deployment.
    pub max_payload_bytes: usize,
    /// Maximum members accepted in one atomic all-settled child group.
    pub max_all_children: usize,
    /// Stable handler names and classifications understood by this worker deployment.
    pub handlers: Vec<(String, crate::tasks::TaskKind)>,
    /// Validated named lanes; stores coordinate only their global rate policies.
    pub lanes: Vec<TaskLaneConf>,
    /// Immutable per-handler idempotency rules shared by all workers.
    pub idempotency: Vec<TaskIdempotencyConf>,
    /// Shared polling cadence used to throttle failed lifecycle hooks.
    pub poll_interval: Duration,
}

/// Store-visible identity for one durable task-targeted emitter schedule.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskScheduleConf {
    /// Stable cursor name.
    pub name: String,
    /// Registered task handler receiving the produced payload.
    pub task: String,
    /// Source family, such as `cron` or `periodic`.
    pub source: String,
    /// Normalized source configuration.
    pub expression: String,
    /// Initial activation policy.
    pub start: String,
}

/// One atomically cursor-coordinated scheduled submission.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ScheduledTaskWrite {
    /// Stable schedule cursor name.
    pub name: String,
    /// Source occurrence represented by this submission.
    pub occurrence: chrono::DateTime<chrono::Utc>,
    /// Fully normalized task write.
    pub write: TaskWrite,
}

/// One batched schedule-cursor snapshot using the store's authoritative clock.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct TaskScheduleSnapshot {
    /// Database-relative time captured with the cursor query.
    pub now: chrono::DateTime<chrono::Utc>,
    /// Existing cursors keyed by stable schedule name.
    pub cursors: HashMap<String, chrono::DateTime<chrono::Utc>>,
}

/// Store-visible identity rule for one idempotent task handler.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskIdempotencyConf {
    /// Stable registered handler name.
    pub handler: String,
    /// Explicit revision of the typed key derivation rule.
    pub revision: String,
}

impl TaskStoreConf {
    /// Resolves a registered key's retention using the task row's persisted lane.
    pub(crate) fn idempotency_retention(
        &self,
        handler: &str,
        lane: &str,
    ) -> Result<IdempotencyRetention, TaskRuntimeError> {
        if !self
            .idempotency
            .iter()
            .any(|policy| policy.handler == handler)
        {
            return Err(TaskRuntimeError::InvalidConfig(format!(
                "task '{handler}' has no idempotency policy"
            )));
        }
        self.lanes
            .iter()
            .find(|entry| entry.lane().as_str() == lane)
            .map(TaskLaneConf::idempotency_policy)
            .ok_or_else(|| TaskRuntimeError::UnknownLane(lane.into()))
    }
}

/// Persistence and coordination boundary for durable task execution.
#[allow(dead_code)]
pub(crate) trait TaskStore {
    /// Recognizes a native conflict not covered by the shared database error categories.
    #[cfg(any(feature = "mysql", feature = "sqlite"))]
    fn retryable_conflict(&self, _error: &crate::db::DbError) -> bool {
        false
    }

    /// Subscribes to advisory wakes before claims; non-database stores have no listener.
    #[cfg(feature = "postgres")]
    fn start_notifications(
        &self,
        _node: uuid::Uuid,
        _events: tokio::sync::broadcast::Sender<crate::tasks::client::RunnerEvent>,
        _shutdown: crate::notifiers::CancellationNotifier,
    ) -> impl Future<Output = Result<Option<tokio::task::JoinHandle<()>>, TaskRuntimeError>> + Send
    {
        async { Ok(None) }
    }
    /// Registers a runner using store time; duplicate registration preserves timestamps.
    fn register_node<'a>(
        &'a self,
        node: &'a uuid::Uuid,
    ) -> impl Future<Output = Result<(), TaskRuntimeError>> + Send + 'a;

    /// Refreshes an existing node, then retires stale peers using store time.
    /// False means the caller is missing; it is never recreated and no peers are retired.
    fn heartbeat<'a>(
        &'a self,
        node: &'a uuid::Uuid,
        stale_after: Duration,
    ) -> impl Future<Output = Result<bool, TaskRuntimeError>> + Send + 'a;

    /// Returns running claims to pending, preserving checkpoints and attempt budgets.
    /// None is exclusively for standalone startup after the prior runner has stopped.
    /// Some(node) requires that node's execution and database operations to be settled.
    fn return_claims(
        &self,
        node: Option<uuid::Uuid>,
    ) -> impl Future<Output = Result<u64, TaskRuntimeError>> + Send + '_;

    /// Sets up worker coordination using configuration supplied at construction.
    fn initialize(&self) -> impl Future<Output = Result<(), TaskRuntimeError>> + Send + '_;

    /// Claims bounded work for every supplied lane and returns its wake hint.
    fn claim_tasks<'a>(
        &'a self,
        runner_id: &'a uuid::Uuid,
        claims: &'a [LaneClaim],
    ) -> impl Future<Output = Result<TaskPoll, StoreFailure<TaskPoll>>> + Send + 'a;

    /// Atomically accepts fenced execution outcomes or explicit terminal cancellations.
    fn commit_tasks<'a>(
        &'a self,
        commits: &'a [TaskCommit],
    ) -> impl Future<Output = Result<CommitResult, StoreFailure<CommitResult>>> + Send + 'a;

    /// Coordinates existing lane leases and hooks without claiming tasks.
    fn coordinate_lanes<'a>(
        &'a self,
        runner_id: &'a uuid::Uuid,
        lanes: &'a [LaneClaim],
    ) -> impl Future<Output = Result<TaskPoll, StoreFailure<TaskPoll>>> + Send + 'a;

    /// Resolves a claim whose commit acknowledgement was lost, without claiming again.
    fn recover_claims<'a>(
        &'a self,
        node: &'a uuid::Uuid,
        claims: &'a [LaneClaim],
        prepared: TaskPoll,
    ) -> impl Future<Output = Result<TaskPoll, StoreFailure<TaskPoll>>> + Send + 'a;

    /// Reconciles exact output identities before retrying still-owned outcomes.
    fn recover_outputs<'a>(
        &'a self,
        node: &'a uuid::Uuid,
        commits: &'a [TaskCommit],
        prepared: CommitResult,
    ) -> impl Future<Output = Result<CommitResult, StoreFailure<CommitResult>>> + Send + 'a;

    /// Stores a batch of task intents and resolves idempotency receipts.
    fn store_tasks(
        &self,
        writes: Vec<TaskWrite>,
    ) -> impl Future<Output = Result<Vec<TaskReceipt>, TaskRuntimeError>> + Send + '_;

    /// Inserts immediate tasks under the registered receiver's node when delivery slots exist.
    /// Producers without an endpoint retain ordinary pending insertion.
    fn store_admitted<'a>(
        &'a self,
        writes: Vec<TaskWrite>,
        _node: &'a uuid::Uuid,
        _limit: usize,
    ) -> impl Future<Output = Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError>> + Send + 'a
    {
        let future = self.store_tasks(writes);
        async move { Ok((future.await?, Vec::new())) }
    }

    /// Reuses ordinary atomic commits with operation-local cached Flow bases and input capacity.
    fn commit_admitted<'a>(
        &'a self,
        commits: &'a [TaskCommit],
        _node: &'a uuid::Uuid,
        _limit: usize,
        _cached: &'a [Arc<TaskRecord>],
    ) -> impl Future<Output = Result<CommitResult, StoreFailure<CommitResult>>> + Send + 'a {
        self.commit_tasks(commits)
    }

    /// Reads durable cursors and the store-relative current time in one snapshot.
    fn schedule_snapshot<'a>(
        &'a self,
        names: &'a [String],
    ) -> impl Future<Output = Result<TaskScheduleSnapshot, TaskRuntimeError>> + Send + 'a;

    /// Stores one task and advances its durable schedule cursor atomically.
    fn store_scheduled(
        &self,
        write: ScheduledTaskWrite,
    ) -> impl Future<Output = Result<Option<TaskReceipt>, TaskRuntimeError>> + Send + '_;

    /// Moves non-running work between configured lanes.
    fn reassign_lane<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
    ) -> impl Future<Output = Result<u64, TaskRuntimeError>> + Send + 'a;

    /// Advances only the readiness of a future, ownerless Pending task.
    fn wake(&self, id: TaskId) -> impl Future<Output = Result<bool, TaskRuntimeError>> + Send + '_;

    /// Releases holds still owned by the requested terminal tasks.
    fn release_idempotency<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> impl Future<Output = Result<u64, TaskRuntimeError>> + Send + 'a;

    /// Consumes one bounded set of active topic waits atomically.
    fn publish<'a>(
        &'a self,
        _topic: &'a str,
        _input: &'a str,
    ) -> impl Future<Output = Result<crate::tasks::PublishResult, TaskRuntimeError>> + Send + 'a
    {
        async {
            Err(TaskRuntimeError::InvalidOptions(
                "Task publication is not supported by this store".into(),
            ))
        }
    }

    /// Resumes one suspended task with typed serialized input.
    fn resume<'a>(
        &'a self,
        id: TaskId,
        input: String,
    ) -> impl Future<Output = Result<bool, TaskRuntimeError>> + Send + 'a;

    /// Lists persisted tasks through bounded filters.
    fn list_tasks(
        &self,
        filter: TaskFilter,
    ) -> impl Future<Output = Result<crate::routes::Page<TaskRecord>, TaskRuntimeError>> + Send + '_;

    /// Distinguishes an absent task from an existing top-level Flow or an invalid target.
    fn root_flow(
        &self,
        id: TaskId,
    ) -> impl Future<Output = Result<Option<bool>, TaskRuntimeError>> + Send + '_;

    /// Reads one fresh, ID-ordered page of active workflow descendants.
    fn active_descendants(
        &self,
        root: TaskId,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<TaskId>, TaskRuntimeError>> + Send + '_;

    /// Reads the durable cancellation flag only. A missing task is an error.
    fn cancellation(
        &self,
        id: TaskId,
    ) -> impl Future<Output = Result<bool, TaskRuntimeError>> + Send + '_;

    /// Reads one persisted task by identifier.
    fn get_task(
        &self,
        id: TaskId,
    ) -> impl Future<Output = Result<Option<TaskRecord>, TaskRuntimeError>> + Send + '_;
}

impl<T: TaskStore + Send + Sync + ?Sized> TaskStore for Arc<T> {
    async fn root_flow(&self, id: TaskId) -> Result<Option<bool>, TaskRuntimeError> {
        (**self).root_flow(id).await
    }

    async fn active_descendants(
        &self,
        root: TaskId,
        limit: usize,
    ) -> Result<Vec<TaskId>, TaskRuntimeError> {
        (**self).active_descendants(root, limit).await
    }

    async fn cancellation(&self, id: TaskId) -> Result<bool, TaskRuntimeError> {
        (**self).cancellation(id).await
    }

    #[cfg(any(feature = "mysql", feature = "sqlite"))]
    fn retryable_conflict(&self, error: &crate::db::DbError) -> bool {
        (**self).retryable_conflict(error)
    }

    async fn store_admitted(
        &self,
        writes: Vec<TaskWrite>,
        node: &uuid::Uuid,
        limit: usize,
    ) -> Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError> {
        (**self).store_admitted(writes, node, limit).await
    }

    async fn commit_admitted(
        &self,
        commits: &[TaskCommit],
        node: &uuid::Uuid,
        limit: usize,
        cached: &[Arc<TaskRecord>],
    ) -> Result<CommitResult, StoreFailure<CommitResult>> {
        (**self).commit_admitted(commits, node, limit, cached).await
    }
    async fn register_node(&self, node: &uuid::Uuid) -> Result<(), TaskRuntimeError> {
        (**self).register_node(node).await
    }

    #[cfg(feature = "postgres")]
    async fn start_notifications(
        &self,
        node: uuid::Uuid,
        events: tokio::sync::broadcast::Sender<crate::tasks::client::RunnerEvent>,
        shutdown: crate::notifiers::CancellationNotifier,
    ) -> Result<Option<tokio::task::JoinHandle<()>>, TaskRuntimeError> {
        (**self).start_notifications(node, events, shutdown).await
    }

    async fn heartbeat(
        &self,
        node: &uuid::Uuid,
        stale_after: Duration,
    ) -> Result<bool, TaskRuntimeError> {
        (**self).heartbeat(node, stale_after).await
    }

    async fn return_claims(&self, node: Option<uuid::Uuid>) -> Result<u64, TaskRuntimeError> {
        (**self).return_claims(node).await
    }

    async fn initialize(&self) -> Result<(), TaskRuntimeError> {
        (**self).initialize().await
    }

    async fn claim_tasks(
        &self,
        runner_id: &uuid::Uuid,
        claims: &[LaneClaim],
    ) -> Result<TaskPoll, StoreFailure<TaskPoll>> {
        (**self).claim_tasks(runner_id, claims).await
    }

    async fn commit_tasks(
        &self,
        commits: &[TaskCommit],
    ) -> Result<CommitResult, StoreFailure<CommitResult>> {
        (**self).commit_tasks(commits).await
    }

    async fn coordinate_lanes(
        &self,
        runner_id: &uuid::Uuid,
        lanes: &[LaneClaim],
    ) -> Result<TaskPoll, StoreFailure<TaskPoll>> {
        (**self).coordinate_lanes(runner_id, lanes).await
    }

    async fn recover_claims(
        &self,
        node: &uuid::Uuid,
        claims: &[LaneClaim],
        prepared: TaskPoll,
    ) -> Result<TaskPoll, StoreFailure<TaskPoll>> {
        (**self).recover_claims(node, claims, prepared).await
    }

    async fn recover_outputs(
        &self,
        node: &uuid::Uuid,
        commits: &[TaskCommit],
        prepared: CommitResult,
    ) -> Result<CommitResult, StoreFailure<CommitResult>> {
        (**self).recover_outputs(node, commits, prepared).await
    }

    async fn store_tasks(
        &self,
        writes: Vec<TaskWrite>,
    ) -> Result<Vec<TaskReceipt>, TaskRuntimeError> {
        (**self).store_tasks(writes).await
    }

    async fn schedule_snapshot(
        &self,
        names: &[String],
    ) -> Result<TaskScheduleSnapshot, TaskRuntimeError> {
        (**self).schedule_snapshot(names).await
    }

    async fn store_scheduled(
        &self,
        write: ScheduledTaskWrite,
    ) -> Result<Option<TaskReceipt>, TaskRuntimeError> {
        (**self).store_scheduled(write).await
    }

    async fn reassign_lane(&self, from: &str, to: &str) -> Result<u64, TaskRuntimeError> {
        (**self).reassign_lane(from, to).await
    }

    async fn wake(&self, id: TaskId) -> Result<bool, TaskRuntimeError> {
        (**self).wake(id).await
    }

    async fn release_idempotency(&self, ids: &[TaskId]) -> Result<u64, TaskRuntimeError> {
        (**self).release_idempotency(ids).await
    }

    async fn publish(
        &self,
        topic: &str,
        input: &str,
    ) -> Result<crate::tasks::PublishResult, TaskRuntimeError> {
        (**self).publish(topic, input).await
    }

    async fn resume(&self, id: TaskId, input: String) -> Result<bool, TaskRuntimeError> {
        (**self).resume(id, input).await
    }

    async fn list_tasks(
        &self,
        filter: TaskFilter,
    ) -> Result<crate::routes::Page<TaskRecord>, TaskRuntimeError> {
        (**self).list_tasks(filter).await
    }

    async fn get_task(&self, id: TaskId) -> Result<Option<TaskRecord>, TaskRuntimeError> {
        (**self).get_task(id).await
    }
}

/// Rejects claim-capable requests at the maintenance-only store boundary.
pub(crate) fn validate_coordination(claims: &[LaneClaim]) -> Result<(), TaskRuntimeError> {
    if claims
        .iter()
        .any(|claim| claim.owner.as_ref().is_none_or(|owner| owner.allow_claim))
    {
        return Err(TaskRuntimeError::InvalidOptions(
            "lane coordination cannot claim work".into(),
        ));
    }
    Ok(())
}
