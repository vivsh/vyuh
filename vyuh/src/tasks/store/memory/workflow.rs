//! Operation-local staging for the memory store's atomic workflow transitions.
use super::workflow;
use crate::tasks::{models::ShareRole, store::sharing};

use crate::tasks::{
    CommitResult, LaneClaim, LaneOwnerPhase, TaskCommit, TaskId, TaskKind, TaskLane, TaskOutcome,
    TaskPoll, TaskReceipt, TaskRecord, TaskRuntimeError, TaskStatus, TaskWrite,
};
use std::{collections::HashMap, sync::Arc, time::Duration};

use super::lane_owner::{memory_activate, memory_owner_poll};
use super::queries::{finalize_idempotency, is_due};
use super::store::{
    MemoryState, MemoryTaskStore, append_tasks, apply_outcome, claim_tasks_state,
    commit_outcomes_state, memory_commit_allowed, release_keys, stage_write, validate_write_lanes,
};

impl MemoryTaskStore {
    /// Validates and stages insertion plus direct ownership under the existing store mutex.
    pub(super) async fn store_admitted_impl(
        &self,
        writes: Vec<TaskWrite>,
        node: &uuid::Uuid,
        limit: usize,
    ) -> Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError> {
        let mut state = self.state.lock().await;
        if !state.nodes.contains_key(node) {
            return Err(TaskRuntimeError::TaskExecutionError(
                "task node registration missing".into(),
            ));
        }
        validate_write_lanes(&state, &writes)?;
        let now = chrono::Utc::now();
        let mut staged = Vec::with_capacity(writes.len());
        let mut receipts = Vec::with_capacity(writes.len());
        let mut topics = Vec::new();
        let mut late = sharing::LateGroups::default();
        let mut used = 0;
        for write in writes {
            receipts.push(stage_write(
                &state,
                &mut staged,
                write,
                now,
                &mut topics,
                &mut used,
                &mut late,
            )?);
        }
        let mut tasks = Vec::new();
        if let Some(conf) = &state.conf {
            for record in &mut staged {
                if tasks.len() < limit
                    && crate::tasks::store::transitions::direct(record, conf, now)
                {
                    crate::tasks::store::transitions::admit(record, *node, now)?;
                    tasks.push(record.clone());
                }
            }
        }
        staged.extend(late.drainers(topics.iter().filter_map(|(_, key)| key.as_deref())));
        append_tasks(&mut state, staged);
        install_topics(&mut state, topics);
        Ok((receipts, tasks))
    }
}

/// Promotes eligible local children or validated cached resumes inside the atomic store operation.
#[allow(clippy::too_many_arguments)]
pub(super) fn admit_committed(
    state: &mut MemoryState,
    before: usize,
    commits: &[TaskCommit],
    node: uuid::Uuid,
    mut limit: usize,
    cached: &[Arc<TaskRecord>],
    now: chrono::DateTime<chrono::Utc>,
    result: &mut CommitResult,
) {
    let Some(conf) = &state.conf else {
        return;
    };
    for (index, task) in state.tasks.iter_mut().enumerate() {
        let cache_match = cached.iter().any(|base| {
            base.id == task.id
                && base.node_id.is_none()
                && base.attempts == task.attempts
                && base.status == TaskStatus::Suspended
                && base.lane == task.lane
        });
        let candidate = index >= before
            || (cache_match
                && task.node_id.is_none()
                && task.updated_at == now
                && !state.waits.contains_key(&task.id));
        if candidate
            && task.share_role != ShareRole::Drainer
            && limit > 0
            && task.node_id.is_none()
            && crate::tasks::store::transitions::sticky(task, conf)
            && task.attempts < i32::MAX
            && task.step_attempts < i32::MAX
            && crate::tasks::store::transitions::direct(task, conf, now)
        {
            let mut admitted = task.clone();
            if crate::tasks::store::transitions::admit(&mut admitted, node, now).is_ok() {
                *task = admitted;
                limit -= 1;
                result.tasks.push(Arc::new(task.clone()));
            }
        }
        if task.kind == TaskKind::Flow
            && commits.iter().any(|commit| commit.task_id() == task.id)
            && !result.rejected.contains(&task.id)
            && !matches!(state.waits.get(&task.id), Some(TaskWait::Select(_)))
        {
            result.tasks.push(Arc::new(task.clone()));
        }
    }
}

/// Rolls back touched rows and bounded lane state if any phase of a turn fails.
pub(super) fn atomic_operation(
    state: &mut MemoryState,
    runner: Option<&uuid::Uuid>,
    claims: &[LaneClaim],
    commits: &[TaskCommit],
    batch_size: usize,
    lease: Duration,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(TaskPoll, CommitResult), TaskRuntimeError> {
    let maximum = state
        .conf
        .as_ref()
        .map_or(256, |conf| conf.max_all_children);
    crate::tasks::store::transitions::validate_turn(commits, batch_size, maximum)?;
    let rates = state.rates.clone();
    let locks = state.lane_locks.clone();
    let mut undo = Vec::new();
    let result = run_turn(state, runner, claims, commits, lease, now, &mut undo);
    if result.is_err() {
        for original in undo.into_iter().rev() {
            if let Some(task) = state.tasks.iter_mut().find(|task| task.id == original.id) {
                *task = original;
            }
        }
        state.rates = rates;
        state.lane_locks = locks;
    }
    result
}

/// Keeps generated work out of claim selection, finalizing only after fallible work succeeds.
fn run_turn(
    state: &mut MemoryState,
    runner: Option<&uuid::Uuid>,
    claims: &[LaneClaim],
    commits: &[TaskCommit],
    lease: Duration,
    now: chrono::DateTime<chrono::Utc>,
    undo: &mut Vec<TaskRecord>,
) -> Result<(TaskPoll, CommitResult), TaskRuntimeError> {
    let mut rejected = Vec::new();
    let mut used = 0;
    let (mut children, mut deliveries, waits, topics) =
        commit_outcomes_state(state, commits, now, undo, &mut rejected, &mut used)?;
    let phases = state
        .lane_locks
        .iter()
        .map(|(name, row)| (name.clone(), row.phase))
        .collect::<HashMap<_, _>>();
    let mut poll = if let Some(runner) = runner {
        claim_tasks_state(state, runner, claims, lease, now, &mut deliveries, undo)?
    } else {
        TaskPoll {
            lanes: Vec::new(),
            wake_lanes: Vec::new(),
        }
    };
    workflow::materialize(state, &mut poll);
    release_keys(state, undo);
    let mut wake_lanes = workflow::install(state, waits, now);
    install_topics(state, topics);
    complete_followers(
        state,
        &mut children,
        undo,
        &mut deliveries,
        &mut wake_lanes,
        now,
        &mut used,
    );
    wake_lanes.extend(finalize_workflow(state, children, deliveries, now));
    workflow::clear_terminal(state, undo);
    reconcile_poll(state, &mut poll, &wake_lanes, &phases, now);
    poll.wake_lanes = wake_lanes.clone();
    Ok((
        poll,
        CommitResult {
            wake_lanes,
            rejected,
            tasks: Vec::new(),
        },
    ))
}

pub(super) fn install_topics(state: &mut MemoryState, topics: Vec<(TaskId, Option<Vec<u8>>)>) {
    for (id, topic) in topics {
        if let Some(topic) = topic {
            state.topic_waits.insert(id, topic);
        } else {
            state.topic_waits.remove(&id);
        }
    }
}

/// Includes subscribers staged in the same turn and emits only accepted parent deliveries.
fn complete_followers(
    state: &mut MemoryState,
    children: &mut Vec<TaskRecord>,
    undo: &[TaskRecord],
    deliveries: &mut Vec<(TaskId, TaskId, String)>,
    wake_lanes: &mut Vec<TaskLane>,
    now: chrono::DateTime<chrono::Utc>,
    used: &mut usize,
) {
    for before in undo
        .iter()
        .filter(|row| matches!(row.share_role, ShareRole::Publisher | ShareRole::Drainer))
    {
        let drainer = before.share_role == ShareRole::Drainer;
        let (publisher, topic_id) = if drainer {
            if !state
                .tasks
                .iter()
                .any(|r| r.id == before.id && r.status == TaskStatus::Succeeded)
            {
                continue;
            }
            let Ok(id) = sharing::source(&before.input, before.id) else {
                continue;
            };
            id
        } else {
            (before.id, before.id)
        };
        let Some((status, result)) = state
            .tasks
            .iter()
            .find(|row| {
                row.id == publisher
                    && matches!(row.status, TaskStatus::Succeeded | TaskStatus::Failed)
            })
            .and_then(|row| row.last_result.clone().map(|result| (row.status, result)))
        else {
            continue;
        };
        if deliver_page(
            state, children, topic_id, status, &result, deliveries, now, used,
        ) {
            if drainer {
                checkpoint_drainer(state, before.id, wake_lanes, now);
            } else {
                children.push(sharing::drainer(publisher, before.lane.clone(), now));
            }
        }
    }
}

/// Makes a committed continuation eligible and supplies the ordinary poll hint for its lane.
fn checkpoint_drainer(
    state: &mut MemoryState,
    id: TaskId,
    wakes: &mut Vec<TaskLane>,
    now: chrono::DateTime<chrono::Utc>,
) {
    if let Some(row) = state.tasks.iter_mut().find(|row| row.id == id) {
        row.status = TaskStatus::Pending;
        row.step_attempts = 0;
        row.state = Some("null".into());
        row.ready_at = Some(now);
        row.completed_at = None;
        row.last_result = None;
        if let Some(lane) = state.conf.as_ref().and_then(|conf| {
            conf.lanes
                .iter()
                .find(|lane| lane.lane().as_str() == row.lane)
        }) {
            crate::tasks::store::merge_wakes(wakes, [lane.lane()]);
        }
    }
}

/// Clears only delivered private waits; a remaining candidate requests another step.
fn deliver_page(
    state: &mut MemoryState,
    children: &mut [TaskRecord],
    publisher: TaskId,
    status: TaskStatus,
    result: &str,
    deliveries: &mut Vec<(TaskId, TaskId, String)>,
    now: chrono::DateTime<chrono::Utc>,
    used: &mut usize,
) -> bool {
    let topic = sharing::topic(publisher);
    let page = sharing::page_size(result.len());
    let mut count = 0;
    for row in state
        .tasks
        .iter_mut()
        .chain(children.iter_mut())
        .filter(|row| {
            row.share_role == ShareRole::Subscriber && row.status == TaskStatus::Suspended
        })
    {
        if state.topic_waits.get(&row.id) != Some(&topic) {
            continue;
        }
        count += 1;
        if count > page || sharing::take_page(used, result.len(), 1) == 0 {
            return true;
        }
        state.topic_waits.remove(&row.id);
        sharing::complete(row, status, result, now);
        if let Some(parent) = row.parent_id {
            deliveries.push((row.id, parent, result.to_owned()));
        }
    }
    count > page
}

/// Stages accepted task updates and children before mutating any existing task.
pub(super) fn stage_outcomes(
    state: &MemoryState,
    commits: &[TaskCommit],
    now: chrono::DateTime<chrono::Utc>,
    rejected: &mut Vec<TaskId>,
    used: &mut usize,
) -> Result<
    (
        Vec<(usize, TaskRecord)>,
        Vec<TaskRecord>,
        Vec<(TaskId, TaskId, String)>,
        Vec<(TaskId, Option<workflow::TaskWait>)>,
        Vec<(TaskId, Option<Vec<u8>>)>,
    ),
    TaskRuntimeError,
> {
    let mut updates = Vec::with_capacity(commits.len());
    let mut children = Vec::new();
    let mut deliveries = Vec::new();
    let mut waits = Vec::new();
    let mut topics = Vec::new();
    let mut late = sharing::LateGroups::default();
    let mut seen = std::collections::HashSet::with_capacity(commits.len());
    let affected = commits.iter().any(|c| {
        matches!(c.outcome(), Some(TaskOutcome::Select { .. }))
            || matches!(state.waits.get(&c.task_id()), Some(TaskWait::Select(_)))
    });
    let mut order = Vec::new();
    if affected {
        order = select_order(state, commits)?;
    }
    let mut dropped = std::collections::HashSet::new();
    let mut obsolete = std::collections::HashSet::new();
    for i in 0..commits.len() {
        let commit = order
            .get(i)
            .copied()
            .or_else(|| commits.get(i))
            .ok_or_else(|| TaskRuntimeError::TaskExecutionError("Missing staged outcome".into()))?;
        if !seen.insert(commit.task_id()) {
            return Err(TaskRuntimeError::InvalidOptions(
                "duplicate task outcome".into(),
            ));
        }
        if dropped.contains(&commit.task_id()) {
            if !commit.is_cancel() {
                rejected.push(commit.task_id());
            }
            continue;
        }
        if !memory_commit_allowed(state, commit, now)? {
            rejected.push(commit.task_id());
            continue;
        }
        let Some((index, task)) = owned_task(state, commit)? else {
            rejected.push(commit.task_id());
            continue;
        };
        let was_suspended = task.status == TaskStatus::Suspended;
        let old = match state.waits.get(&task.id) {
            Some(TaskWait::Select(old)) => old.as_slice(),
            _ => &[],
        };
        let mut selection = None;
        let replacement;
        let command = if let Some(TaskOutcome::Select {
            state: checkpoint,
            children: proposed,
        }) = commit.outcome()
            && !task.cancelled
            && task.kind == TaskKind::Flow
        {
            replacement = match select_writes(state, task.id, old, proposed) {
                Ok((members, fresh)) => {
                    selection = Some(members);
                    replace_outcome(
                        commit,
                        TaskOutcome::All {
                            state: checkpoint.clone(),
                            children: fresh,
                        },
                    )
                }
                Err(e @ TaskRuntimeError::InvalidOptions(_)) => {
                    replace_outcome(commit, TaskOutcome::fail(e.to_string()))
                }
                Err(e) => return Err(e),
            };
            &replacement
        } else {
            commit
        };
        let task = staged_task(
            state,
            task,
            command,
            now,
            &mut children,
            &mut deliveries,
            &mut topics,
            used,
            &mut late,
        )?;
        if let Some(TaskOutcome::Wait { topic, .. }) = commit.outcome()
            && task.status == TaskStatus::Suspended
        {
            topics.push((task.id, Some(topic.as_bytes().to_vec())));
        } else if was_suspended && task.cancelled {
            topics.push((task.id, None));
        }
        if task.status != TaskStatus::Suspended {
            selection = None;
        }
        for member in old {
            obsolete.insert((task.id, member.id));
            if !task.cancelled
                && !selection
                    .as_ref()
                    .is_some_and(|s| s.iter().any(|m| m.id == member.id))
            {
                let cancel = TaskCommit::Cancel { task_id: member.id };
                if let Some((offset, row)) = owned_task(state, &cancel)? {
                    dropped.insert(row.id);
                    if row.status == TaskStatus::Suspended {
                        topics.push((row.id, None));
                    }
                    let cancelled = staged_task(
                        state,
                        row,
                        &cancel,
                        now,
                        &mut children,
                        &mut deliveries,
                        &mut topics,
                        used,
                        &mut late,
                    )?;
                    updates.push((offset, cancelled));
                }
            }
        }
        if let Some(members) = selection {
            waits.push((task.id, Some(TaskWait::Select(members))));
        } else if matches!(commit.outcome(), Some(TaskOutcome::All { .. }))
            && task.status == TaskStatus::Suspended
        {
            waits.push((task.id, Some(workflow::prepared_wait(task.id, &children))));
        } else if !old.is_empty() {
            waits.push((task.id, None));
        }
        updates.push((index, task));
    }
    if !obsolete.is_empty() {
        deliveries.retain(|(child, parent, _)| !obsolete.contains(&(*parent, *child)));
    }
    children.extend(late.drainers(topics.iter().filter_map(|(_, key)| key.as_deref())));
    Ok((updates, children, deliveries, waits, topics))
}

/// Orders only overlapping select decisions: an outer owner's cancellation must win
/// before a dropped nested Flow can apply its own child-side effects.
fn select_order<'a>(
    state: &MemoryState,
    commits: &'a [TaskCommit],
) -> Result<Vec<&'a TaskCommit>, TaskRuntimeError> {
    let commands: HashMap<_, _> = commits.iter().map(|c| (c.task_id(), c)).collect();
    let mut parent = HashMap::new();
    for c in commits {
        if let Some(TaskWait::Select(members)) = state.waits.get(&c.task_id()) {
            for member in members {
                if commands.contains_key(&member.id) {
                    parent.insert(member.id, c.task_id());
                }
            }
        }
    }
    let mut ordered = Vec::with_capacity(commits.len());
    let mut placed = std::collections::HashSet::new();
    for c in commits {
        let mut chain = Vec::new();
        let mut cursor = c;
        while placed.insert(cursor.task_id()) {
            chain.push(cursor);
            let Some(next) = parent.get(&cursor.task_id()).and_then(|p| commands.get(p)) else {
                break;
            };
            cursor = next;
        }
        ordered.extend(chain.into_iter().rev());
    }
    if ordered.len() != commits.len() {
        return Err(TaskRuntimeError::InvalidOptions(
            "duplicate task outcome".into(),
        ));
    }
    Ok(ordered)
}

/// Checks authoritative membership before preparing new child identities.
fn select_writes(
    state: &MemoryState,
    parent: TaskId,
    old: &[crate::tasks::store::select::Member],
    proposed: &[TaskWrite],
) -> Result<(Vec<crate::tasks::store::select::Member>, Vec<TaskWrite>), TaskRuntimeError> {
    let conf = state
        .conf
        .as_ref()
        .ok_or_else(|| TaskRuntimeError::InvalidConfig("Store not initialized".into()))?;
    crate::tasks::store::transitions::validate_group(proposed, conf)?;
    let previous = old
        .iter()
        .map(|m| {
            let child = state
                .tasks
                .iter()
                .find(|r| r.id == m.id && r.parent_id == Some(parent))
                .ok_or_else(|| {
                    TaskRuntimeError::TaskExecutionError("Missing select member".into())
                })?;
            Ok((*m, child.name.as_str(), child.idempotency_key.as_deref()))
        })
        .collect::<Result<Vec<_>, TaskRuntimeError>>()?;
    let (members, fresh, _) =
        crate::tasks::store::select::reconcile(previous, proposed, conf.max_all_children)?;
    Ok((members, fresh.into_iter().cloned().collect()))
}

/// Uses the original execution fence for the store-prepared transition.
fn replace_outcome(commit: &TaskCommit, outcome: TaskOutcome) -> TaskCommit {
    match commit {
        TaskCommit::Outcome {
            task_id,
            node_id,
            lane,
            attempts,
            owner_token,
            fanout_bytes,
            ..
        } => TaskCommit::Outcome {
            task_id: *task_id,
            node_id: *node_id,
            lane: *lane,
            attempts: *attempts,
            owner_token: owner_token.clone(),
            from_select: commit.from_select(),
            fanout_bytes: *fanout_bytes,
            outcome,
        },
        TaskCommit::Cancel { task_id } => TaskCommit::Cancel { task_id: *task_id },
    }
}

/// Advances at most one bounded set while the memory store owns the mutex.
pub(super) fn publish(
    state: &mut MemoryState,
    topic: &str,
    input: &str,
) -> crate::tasks::PublishResult {
    let limit = crate::tasks::publication::page_size(input.len());
    let mut ordered = std::collections::BTreeSet::new();
    for (&id, _) in state
        .topic_waits
        .iter()
        .filter(|(_, key)| key.as_slice() == topic.as_bytes())
    {
        ordered.insert(id);
        if ordered.len() > limit + 1 {
            ordered.pop_last();
        }
    }
    let more = ordered.len() > limit;
    let now = chrono::Utc::now();
    let mut resumed = 0;
    for task in &mut state.tasks {
        if ordered.contains(&task.id)
            && (!more || Some(&task.id) != ordered.last())
            && task.status == TaskStatus::Suspended
            && !task.cancelled
        {
            task.status = TaskStatus::Pending;
            task.resume_input = Some(input.to_owned());
            task.ready_at = Some(now);
            task.updated_at = now;
            state.topic_waits.remove(&task.id);
            resumed += 1;
        }
    }
    crate::tasks::PublishResult { resumed, more }
}

/// Borrows only the authoritative row still owned by the outcome's runner and lane.
fn owned_task<'a>(
    state: &'a MemoryState,
    commit: &TaskCommit,
) -> Result<Option<(usize, &'a TaskRecord)>, TaskRuntimeError> {
    let owned = state.tasks.iter().enumerate().find(|(_, task)| {
        task.id == commit.task_id() && commit.accepts(task.status, task.node_id, task.attempts)
    });
    if let Some((_, task)) = owned
        && commit.lane().is_some_and(|lane| task.lane != lane.as_str())
    {
        return Err(TaskRuntimeError::UnknownLane(task.lane.clone()));
    }
    Ok(owned)
}

/// Calculates an accepted row's checkpoint and delivery without mutating stored tasks.
fn staged_task(
    state: &MemoryState,
    task: &TaskRecord,
    commit: &TaskCommit,
    now: chrono::DateTime<chrono::Utc>,
    children: &mut Vec<TaskRecord>,
    deliveries: &mut Vec<(TaskId, TaskId, String)>,
    topics: &mut Vec<(TaskId, Option<Vec<u8>>)>,
    used: &mut usize,
    late: &mut sharing::LateGroups,
) -> Result<TaskRecord, TaskRuntimeError> {
    let conf = state
        .conf
        .as_ref()
        .ok_or_else(|| TaskRuntimeError::InvalidConfig("task store is not initialized".into()))?;
    let mut task = task.clone();
    task.cancelled |= commit.is_cancel();
    let outcome = commit
        .outcome()
        .cloned()
        .unwrap_or_else(crate::tasks::store::transitions::cancellation);
    let outcome = if task.cancelled {
        crate::tasks::store::transitions::cancellation()
    } else if task.share_role == ShareRole::Drainer
        && matches!(outcome, TaskOutcome::Complete)
        && !sharing::source(&task.input, task.id).is_ok_and(|(id, _)| {
            state.tasks.iter().any(|r| {
                r.id == id
                    && r.share_role == ShareRole::Publisher
                    && matches!(r.status, TaskStatus::Succeeded | TaskStatus::Failed)
                    && r.last_result.is_some()
            })
        })
    {
        TaskOutcome::fail("Shared drainer publisher result missing")
    } else if let Some(error) =
        crate::tasks::store::transitions::capability_error(task.kind, &outcome, &conf.handlers)
    {
        TaskOutcome::fail(error)
    } else {
        prepare_spawn(
            state, &task, outcome, children, now, deliveries, topics, used, late,
        )?
    };
    let retry = conf
        .lanes
        .iter()
        .find(|lane| lane.lane().as_str() == task.lane)
        .map(|lane| lane.retry_policy())
        .ok_or_else(|| TaskRuntimeError::UnknownLane(task.lane.clone()))?;
    apply_outcome(&mut task, outcome, retry, now, conf.max_payload_bytes)?;
    if task.share_role != ShareRole::Subscriber {
        finalize_idempotency(&mut task, conf, now)?;
    }
    queue_delivery(&task, deliveries)?;
    Ok(task)
}

/// Resolves child identity conflicts without adopting an independent task.
fn prepare_spawn(
    state: &MemoryState,
    parent: &TaskRecord,
    outcome: TaskOutcome,
    children: &mut Vec<TaskRecord>,
    now: chrono::DateTime<chrono::Utc>,
    deliveries: &mut Vec<(TaskId, TaskId, String)>,
    topics: &mut Vec<(TaskId, Option<Vec<u8>>)>,
    used: &mut usize,
    late: &mut sharing::LateGroups,
) -> Result<TaskOutcome, TaskRuntimeError> {
    if let TaskOutcome::All {
        state: checkpoint,
        children: group,
    } = outcome
    {
        return workflow::prepare(
            state, parent, checkpoint, group, children, now, topics, used, late,
        );
    }
    let TaskOutcome::Spawn {
        state: checkpoint,
        mut child,
    } = outcome
    else {
        return Ok(outcome);
    };
    validate_write_lanes(state, std::slice::from_ref(&child))?;
    child.record.parent_id = Some(parent.id);
    child.record.root_id = Some(parent.root_id.unwrap_or(parent.id));
    child.record.node_id = None;
    match stage_write(state, children, child, now, topics, used, late) {
        Ok(TaskReceipt::Queued(_)) => {
            if let Some(child) = children.last() {
                queue_delivery(child, deliveries)?;
            }
            Ok(TaskOutcome::Suspend { state: checkpoint })
        }
        Ok(TaskReceipt::KeyHeld) | Err(TaskRuntimeError::AlreadyExists(_)) => Ok(
            TaskOutcome::fail("Child task identity conflicts with an existing task"),
        ),
        Err(error) => Err(error),
    }
}

/// Captures a terminal child result while its accepted transition is still available.
pub(super) fn queue_delivery(
    task: &TaskRecord,
    deliveries: &mut Vec<(TaskId, TaskId, String)>,
) -> Result<(), TaskRuntimeError> {
    if let Some(parent) = task.parent_id
        && let Some(result) = crate::tasks::store::transitions::terminal_result(
            task.status,
            task.last_result.as_deref(),
        )?
    {
        deliveries.push((task.id, parent, result.to_owned()));
    }
    Ok(())
}

/// Applies prevalidated workflow writes only after this turn's claim selection.
pub(super) fn finalize_workflow(
    state: &mut MemoryState,
    children: Vec<TaskRecord>,
    deliveries: Vec<(TaskId, TaskId, String)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<TaskLane> {
    let mut names = std::collections::HashSet::new();
    for child in &children {
        names.insert(child.lane.clone());
    }
    append_tasks(state, children);
    let limit = state.payload_limit();
    let mut selecting = HashMap::<TaskId, HashMap<TaskId, String>>::new();
    let ordinary = deliveries
        .into_iter()
        .filter_map(|(child, parent, result)| {
            if matches!(state.waits.get(&parent), Some(TaskWait::Select(_))) {
                selecting.entry(parent).or_default().insert(child, result);
                None
            } else {
                Some((child, parent, result))
            }
        });
    let grouped = group_deliveries(ordinary);
    for (id, finished) in selecting {
        let Some(parent) = state
            .tasks
            .iter_mut()
            .find(|r| r.id == id && !r.cancelled && r.status == TaskStatus::Suspended)
        else {
            continue;
        };
        if let Some(TaskWait::Select(members)) = state.waits.get_mut(&id) {
            let outcome = crate::tasks::store::select::offer(id, members, limit, |child| {
                finished
                    .get(&child)
                    .map(|r| (TaskStatus::Succeeded, Some(r.as_str())))
            });
            if let Some(resume) = outcome.unwrap_or_else(|_| {
                Some(crate::tasks::result::failure(
                    id,
                    "Invalid select member result".into(),
                    limit,
                ))
            }) {
                parent.status = TaskStatus::Pending;
                parent.resume_input = Some(resume);
                parent.ready_at = Some(now);
                parent.updated_at = now;
                names.insert(parent.lane.clone());
            }
        }
    }
    for (id, (count, result)) in grouped {
        if let Some(parent) = state
            .tasks
            .iter_mut()
            .find(|task| task.id == id && !task.cancelled && task.status == TaskStatus::Suspended)
        {
            if let Some(TaskWait::All {
                remaining_completions,
                ..
            }) = state.waits.get_mut(&id)
            {
                let remaining = remaining_completions.checked_sub(count);
                if remaining.is_none_or(|remaining| remaining < 0) {
                    parent.resume_input = Some(crate::tasks::store::transitions::failure(
                        id,
                        "All completion counter underflow",
                        limit,
                    ));
                    state.waits.remove(&id);
                } else {
                    *remaining_completions = remaining.unwrap_or(0);
                    if *remaining_completions > 0 {
                        continue;
                    }
                }
            } else {
                parent.resume_input = Some(result);
            }
            parent.status = TaskStatus::Pending;
            parent.ready_at = Some(now);
            parent.updated_at = now;
            names.insert(parent.lane.clone());
        }
    }
    state
        .conf
        .as_ref()
        .into_iter()
        .flat_map(|conf| &conf.lanes)
        .filter_map(|lane| names.contains(lane.lane().as_str()).then_some(lane.lane()))
        .collect()
}

fn group_deliveries(
    deliveries: impl Iterator<Item = (TaskId, TaskId, String)>,
) -> std::collections::BTreeMap<TaskId, (i32, String)> {
    let mut grouped = std::collections::BTreeMap::new();
    for (_, id, result) in deliveries {
        grouped.entry(id).or_insert((0, result)).0 += 1;
    }
    grouped
}

/// On re-arm, already-terminal retained branches must be offered without another completion.
fn offer_select(
    state: &MemoryState,
    parent: TaskId,
    members: &mut [crate::tasks::store::select::Member],
) -> Option<String> {
    crate::tasks::store::select::offer(parent, members, state.payload_limit(), |id| {
        state
            .tasks
            .iter()
            .find(|child| child.id == id && child.parent_id == Some(parent))
            .map(|child| (child.status, child.last_result.as_deref()))
    })
    .unwrap_or_else(|_| {
        Some(crate::tasks::result::failure(
            parent,
            "Invalid select member result".into(),
            state.payload_limit(),
        ))
    })
}

/// Cancels only a newly proposed idle hook when finalization added ready work.
pub(super) fn reconcile_poll(
    state: &mut MemoryState,
    poll: &mut TaskPoll,
    lanes: &[TaskLane],
    phases: &HashMap<String, LaneOwnerPhase>,
    now: chrono::DateTime<chrono::Utc>,
) {
    for lane in &mut poll.lanes {
        if !lanes.contains(&lane.lane) {
            continue;
        }
        lane.next_wake_in = Some(Duration::ZERO);
        if !state
            .tasks
            .iter()
            .any(|task| task.lane == lane.lane.as_str() && is_due(task, now))
        {
            continue;
        }
        if let Some(owner) = state.lane_locks.get_mut(lane.lane.as_str()) {
            owner.empty_since = None;
            if owner.phase == LaneOwnerPhase::Idling
                && phases.get(lane.lane.as_str()) != Some(&LaneOwnerPhase::Idling)
            {
                memory_activate(owner);
                lane.owner = Some(memory_owner_poll(owner, None));
            }
        }
    }
}

#[derive(Clone)]
pub(super) enum TaskWait {
    All {
        children: Vec<TaskId>,
        remaining_completions: i32,
    },
    Select(Vec<crate::tasks::store::select::Member>),
}

/// Records only accepted group identities in submission order before authoritative installation.
pub(super) fn prepared_wait(parent: TaskId, children: &[TaskRecord]) -> TaskWait {
    let group = children
        .iter()
        .filter(|child| child.parent_id == Some(parent));
    let remaining_completions = group
        .clone()
        .filter(|child| !matches!(child.status, TaskStatus::Succeeded | TaskStatus::Failed))
        .count() as i32;
    let children = children
        .iter()
        .filter(|child| child.parent_id == Some(parent))
        .map(|child| child.id)
        .collect::<Vec<_>>();
    TaskWait::All {
        remaining_completions,
        children,
    }
}

/// Stages a whole group, undoing its inserts on any identity conflict.
pub(super) fn prepare(
    state: &MemoryState,
    parent: &TaskRecord,
    checkpoint: String,
    group: Vec<TaskWrite>,
    children: &mut Vec<TaskRecord>,
    now: chrono::DateTime<chrono::Utc>,
    topics: &mut Vec<(TaskId, Option<Vec<u8>>)>,
    used: &mut usize,
    late: &mut sharing::LateGroups,
) -> Result<TaskOutcome, TaskRuntimeError> {
    let conf = state
        .conf
        .as_ref()
        .ok_or_else(|| TaskRuntimeError::InvalidConfig("Store not initialized".into()))?;
    if let Err(error) = crate::tasks::store::transitions::validate_group(&group, conf) {
        return Ok(TaskOutcome::fail(error.to_string()));
    }
    let start = children.len();
    let first_topic = topics.len();
    for mut child in group {
        child.record.parent_id = Some(parent.id);
        child.record.root_id = Some(parent.root_id.unwrap_or(parent.id));
        child.record.node_id = None;
        if !matches!(
            stage_write(state, children, child, now, topics, used, late),
            Ok(TaskReceipt::Queued(_))
        ) {
            children.truncate(start);
            topics.truncate(first_topic);
            return Ok(TaskOutcome::fail(
                "All child preparation or identity conflict",
            ));
        }
    }
    Ok(TaskOutcome::Suspend { state: checkpoint })
}

/// Installs new waits only after all fallible turn operations have succeeded.
pub(super) fn install(
    state: &mut MemoryState,
    waits: Vec<(TaskId, Option<TaskWait>)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<TaskLane> {
    let mut wake = Vec::new();
    for (id, wait) in waits {
        let Some(wait) = wait else {
            state.waits.remove(&id);
            continue;
        };
        let mut wait = wait;
        if let TaskWait::Select(members) = &mut wait
            && let Some(resume) = offer_select(state, id, members)
            && let Some(parent) = state.tasks.iter_mut().find(|r| r.id == id)
        {
            parent.status = TaskStatus::Pending;
            parent.resume_input = Some(resume);
            parent.updated_at = now;
            parent.ready_at = Some(now);
            if let Some(lane) = state
                .conf
                .as_ref()
                .and_then(|c| c.lanes.iter().find(|l| l.lane().as_str() == parent.lane))
            {
                wake.push(lane.lane());
            }
        }
        if matches!(
            wait,
            TaskWait::All {
                remaining_completions: 0,
                ..
            }
        ) && let Some(parent) = state.tasks.iter_mut().find(|task| task.id == id)
        {
            parent.status = TaskStatus::Pending;
            parent.ready_at = Some(now);
            if let Some(lane) = state.conf.as_ref().and_then(|conf| {
                conf.lanes
                    .iter()
                    .find(|lane| lane.lane().as_str() == parent.lane)
            }) {
                wake.push(lane.lane());
            }
        }
        state.waits.insert(id, wait);
    }
    wake
}

/// Materializes only actually claimed parents, persisting input before returning snapshots.
pub(super) fn materialize(state: &mut MemoryState, poll: &mut TaskPoll) {
    for snapshot in poll.lanes.iter_mut().flat_map(|lane| &mut lane.tasks) {
        if matches!(state.waits.get(&snapshot.id), Some(TaskWait::Select(_))) {
            snapshot.from_select = true;
            continue;
        }
        if !matches!(state.waits.get(&snapshot.id), Some(TaskWait::All { .. })) {
            continue;
        }
        let Some(TaskWait::All {
            children,
            remaining_completions,
        }) = state.waits.remove(&snapshot.id)
        else {
            continue;
        };
        let input = aggregate(state, snapshot.id, &children, remaining_completions);
        if let Some(parent) = state.tasks.iter_mut().find(|task| task.id == snapshot.id) {
            parent.resume_input = Some(input);
            *snapshot = parent.clone();
        }
    }
}

/// Borrows terminal member bytes in submission order without copying all results.
fn aggregate(state: &MemoryState, parent: TaskId, children: &[TaskId], remaining: i32) -> String {
    if remaining != 0 {
        return crate::tasks::store::transitions::failure(
            parent,
            "All claimed before completion",
            state.payload_limit(),
        );
    }
    let mut buffer = String::from("{\"Ok\":[");
    for id in children {
        let child = state.tasks.iter().find(|task| task.id == *id);
        let result = child.and_then(|task| task.last_result.as_deref());
        let terminal = child
            .is_some_and(|task| matches!(task.status, TaskStatus::Succeeded | TaskStatus::Failed));
        if let Err(error) = crate::tasks::store::transitions::append_result(
            &mut buffer,
            result,
            terminal,
            state.payload_limit(),
        ) {
            return crate::tasks::store::transitions::failure(parent, error, state.payload_limit());
        }
    }
    buffer.push_str("]}");
    buffer
}

/// Removes metadata only for touched parents whose finalization made it unnecessary.
pub(super) fn clear_terminal(state: &mut MemoryState, touched: &[TaskRecord]) {
    for task in touched {
        if state.waits.contains_key(&task.id)
            && state.tasks.iter().any(|current| {
                current.id == task.id
                    && matches!(current.status, TaskStatus::Succeeded | TaskStatus::Failed)
            })
        {
            state.waits.remove(&task.id);
        }
    }
}
