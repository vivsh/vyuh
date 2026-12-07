//! Bounded workflow preparation and post-claim finalization in the store transaction.
use super::store::DbTaskStore;

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};

use crate::{
    db,
    tasks::{TaskCommit, TaskId, TaskOutcome, TaskRecord, TaskRuntimeError, TaskStatus},
};

#[cfg(feature = "mysql")]
use super::model::TaskIdempotencyRow;
use super::model::TaskRow;
#[cfg(feature = "mysql")]
use crate::tasks::TaskReceipt;

use super::commit::lane_retry;
use super::shared;
#[cfg(feature = "mysql")]
use super::submit::{
    PreparedWrite, load_key_owners, prepare_writes, resolve_owner, upsert_key_owners,
};

use crate::db::Model as _;
use crate::tasks::TaskPoll;

/// Bounds workflow key/result queries and ID-list mutations independently of pipeline capacities.
const QUERY_CHUNK_SIZE: usize = 250;

/// A narrow, operation-local parent write; never loads or rewrites checkpoint data.
#[derive(Debug, Clone, db::Model)]
#[table(name = "vyuh_tasks")]
struct ParentWrite {
    #[column(primary_key)]
    id: uuid::Uuid,
    lane_name: String,
    status: i16,
    resume_input: Option<String>,
    ready_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    remaining_completions: i32,
    kind: i16,
    node_id: Option<uuid::Uuid>,
    attempts: i32,
    step_attempts: i32,
}

/// Reserves child keys in bulk; conflicts fail their parent without aborting siblings.
pub(super) async fn prepare_children<const DEPENDENT: bool>(
    tx: &mut db::DbTransaction<'_>,
    rows: &[TaskRow],
    commands: &HashMap<TaskId, &TaskCommit>,
    conf: &crate::tasks::TaskStoreConf,
    now: DateTime<Utc>,
    batch_size: usize,
    deliveries: &mut Deliveries,
) -> Result<(Vec<TaskRow>, HashSet<TaskId>, Vec<self::WaitWrite>), TaskRuntimeError> {
    if !commands.values().any(|commit| {
        matches!(
            commit.outcome(),
            Some(TaskOutcome::Spawn { .. } | TaskOutcome::All { .. })
        )
    }) {
        return Ok((Vec::new(), HashSet::new(), Vec::new()));
    }
    let (writes, mut conflicts, mut waits) = prepare_groups(rows, commands, conf, now)?;
    if writes.is_empty() {
        return Ok((Vec::new(), conflicts, waits));
    }
    if shared::requested(&writes) {
        let resolved = shared::resolve(tx, writes, now, &mut deliveries.shared_bytes).await?;
        conflicts.extend(resolved.rejected);
        waits.retain(|wait| !conflicts.contains(&TaskId::new(wait.id)));
        stage_subscribers(tx, &resolved.rows, &mut waits, deliveries, now).await?;
        deliveries.topics.extend(resolved.topics);
        return Ok((resolved.rows, conflicts, waits));
    }
    #[cfg(feature = "mysql")]
    let (mut children, found) =
        reserve_children(tx, writes, now, batch_size, !DEPENDENT && waits.is_empty()).await?;
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    let (mut children, found) = super::held::children(tx, writes, now, batch_size).await?;
    conflicts.extend(found);
    #[cfg(feature = "mysql")]
    self::release_rejected(tx, &children, &conflicts, batch_size).await?;
    children.retain(|child| {
        !child
            .parent_id
            .is_some_and(|id| conflicts.contains(&TaskId::new(id)))
    });
    waits.retain(|wait| !conflicts.contains(&TaskId::new(wait.id)));
    Ok((children, conflicts, waits))
}

#[cfg(feature = "mysql")]
/// Reuses the existing owner reservation order on the owner-table backend.
async fn reserve_children(
    tx: &mut db::DbTransaction<'_>,
    writes: Vec<crate::tasks::TaskWrite>,
    now: DateTime<Utc>,
    batch_size: usize,
    single: bool,
) -> Result<(Vec<TaskRow>, HashSet<TaskId>), TaskRuntimeError> {
    let (prepared, mut keys) = prepare_writes(writes, now)?;
    let owners = if single {
        upsert_key_owners(tx, &keys, batch_size).await?;
        load_key_owners(tx, &keys).await?
    } else {
        reserve_group_keys(tx, &mut keys, batch_size).await?
    };
    resolve_children(prepared, owners)
}

/// Derives group lineage and ordered membership without mutating durable key ownership.
#[expect(
    clippy::type_complexity,
    reason = "Invocation-local scratch, not a second lifecycle owner"
)]
fn prepare_groups(
    rows: &[TaskRow],
    commands: &HashMap<TaskId, &TaskCommit>,
    conf: &crate::tasks::TaskStoreConf,
    now: DateTime<Utc>,
) -> Result<
    (
        Vec<crate::tasks::TaskWrite>,
        HashSet<TaskId>,
        Vec<self::WaitWrite>,
    ),
    TaskRuntimeError,
> {
    let (mut writes, mut conflicts, mut waits) = (Vec::new(), HashSet::new(), Vec::new());
    for row in rows {
        if let Some(TaskOutcome::All { children, .. }) = commands
            .get(&TaskId::new(row.id))
            .and_then(|commit| commit.outcome())
        {
            if row.cancelled {
                continue;
            }
            if crate::tasks::TaskKind::from_i16(row.kind)? != crate::tasks::TaskKind::Flow
                || crate::tasks::store::transitions::validate_group(children, conf).is_err()
            {
                conflicts.insert(TaskId::new(row.id));
                continue;
            }
            let ids = children
                .iter()
                .map(|child| child.record.id)
                .collect::<Vec<_>>();
            waits.push(self::WaitWrite::new(row.id, &row.lane_name, &ids, now)?);
            writes.extend(children.iter().map(|child| child_write(row, child)));
            continue;
        }
        if let Some(child) = prepare_child(row, commands, conf)? {
            writes.push(child);
        }
    }
    Ok((writes, conflicts, waits))
}

/// Reserves fan-out keys in stable handler/key order with bounded parameter counts.
#[cfg(feature = "mysql")]
async fn reserve_group_keys(
    tx: &mut db::DbTransaction<'_>,
    keys: &mut [TaskIdempotencyRow],
    batch: usize,
) -> Result<Vec<TaskIdempotencyRow>, TaskRuntimeError> {
    keys.sort_by(|a, b| (&a.task_name, &a.key_value).cmp(&(&b.task_name, &b.key_value)));
    let mut owners = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(batch.clamp(1, QUERY_CHUNK_SIZE)) {
        upsert_key_owners(tx, chunk, batch).await?;
        owners.extend(load_key_owners(tx, chunk).await?);
    }
    Ok(owners)
}

/// Validates one fenced spawn and derives lineage before reserving any child identity.
fn prepare_child(
    row: &TaskRow,
    commands: &HashMap<TaskId, &TaskCommit>,
    conf: &crate::tasks::TaskStoreConf,
) -> Result<Option<crate::tasks::TaskWrite>, TaskRuntimeError> {
    if row.cancelled {
        return Ok(None);
    }
    let Some(outcome @ TaskOutcome::Spawn { child, .. }) = commands
        .get(&TaskId::new(row.id))
        .and_then(|commit| commit.outcome())
    else {
        return Ok(None);
    };
    let kind = crate::tasks::TaskKind::from_i16(row.kind)?;
    if crate::tasks::store::transitions::capability_error(kind, outcome, &conf.handlers).is_some() {
        return Ok(None);
    }
    lane_retry(&conf.lanes, &child.record.lane)?;
    Ok(Some(child_write(row, child)))
}

fn child_write(row: &TaskRow, child: &crate::tasks::TaskWrite) -> crate::tasks::TaskWrite {
    let mut child = child.clone();
    child.record.parent_id = Some(TaskId::new(row.id));
    child.record.root_id = Some(TaskId::new(row.root_id.unwrap_or(row.id)));
    child.record.node_id = None;
    child
}

/// Accepts only newly allocated child identities, never idempotent existing receipts.
#[cfg(feature = "mysql")]
fn resolve_children(
    prepared: Vec<PreparedWrite>,
    owners: Vec<TaskIdempotencyRow>,
) -> Result<(Vec<TaskRow>, HashSet<TaskId>), TaskRuntimeError> {
    let owners = owners
        .into_iter()
        .map(|owner| ((owner.task_name.clone(), owner.key_value.clone()), owner))
        .collect::<HashMap<_, _>>();
    let mut children = Vec::new();
    let mut conflicts = HashSet::new();
    for prepared in prepared {
        let write = prepared.write;
        let receipt = match prepared.owner_key {
            None => TaskReceipt::Queued(write.record.id),
            Some(key) => resolve_owner(owners.get(&key), write.record.id)?,
        };
        if matches!(receipt, TaskReceipt::Queued(_)) {
            children.push(TaskRow::from(write.record));
        } else if let Some(parent) = write.record.parent_id {
            conflicts.insert(parent);
        }
    }
    Ok((children, conflicts))
}

/// Operation-local accepted terminal outcomes and private memberships awaiting installation.
#[derive(Default)]
pub(super) struct Deliveries {
    pub(super) shared_bytes: usize,
    pub(super) parents: Vec<(TaskId, TaskId, String)>,
    pub(super) publishers: Vec<shared::PageSource>,
    pub(super) deferred: Vec<crate::tasks::TaskLane>,
    topics: shared::Topics,
}

/// A late terminal subscriber occupies an all slot without increasing its unfinished count.
async fn stage_subscribers(
    tx: &mut db::DbTransaction<'_>,
    children: &[TaskRow],
    waits: &mut [WaitWrite],
    deliveries: &mut Deliveries,
    now: DateTime<Utc>,
) -> Result<(), TaskRuntimeError> {
    let mut subscribers = Vec::new();
    let waiting: HashMap<_, _> = waits
        .iter()
        .enumerate()
        .map(|(index, wait)| (wait.id, index))
        .collect();
    for child in children.iter().filter(|child| child.share_role == 2) {
        subscribers.push(child.clone());
        if matches!(child.status, 3 | 4) {
            if let Some(index) = child.parent_id.and_then(|id| waiting.get(&id))
                && let Some(wait) = waits.get_mut(*index)
            {
                wait.remaining_completions -= 1;
                if wait.remaining_completions == 0 {
                    wait.status = TaskStatus::Pending.as_i16();
                    wait.ready_at = Some(now);
                }
            } else {
                queue_delivery(child, deliveries)?;
            }
        }
    }
    shared::insert(tx, &subscribers, false).await?;
    Ok(())
}

/// Encodes a terminal accepted child transition for delivery after claim selection.
pub(super) fn queue_delivery(
    row: &TaskRow,
    deliveries: &mut Deliveries,
) -> Result<(), TaskRuntimeError> {
    if row.share_role == 1 && matches!(row.status, 3 | 4) {
        let result = row
            .last_result
            .clone()
            .ok_or_else(|| TaskRuntimeError::TaskExecutionError("Shared result missing".into()))?;
        deliveries.publishers.push(shared::PageSource::Publisher {
            id: TaskId::new(row.id),
            status: row.status,
            result,
            lane: row.lane_name.clone(),
        });
    } else if row.share_role == crate::tasks::models::ShareRole::Drainer as i16
        && row.status == TaskStatus::Succeeded.as_i16()
    {
        let (publisher, topic_id) =
            crate::tasks::store::sharing::source(&row.input, TaskId::new(row.id))?;
        deliveries.publishers.push(shared::PageSource::Drainer {
            id: row.id,
            publisher,
            topic_id,
            lane: row.lane_name.clone(),
        });
    }
    if let Some(parent) = row.parent_id
        && let Some(result) = crate::tasks::store::transitions::terminal_result(
            TaskStatus::from_i16(row.status)?,
            row.last_result.as_deref(),
        )?
    {
        deliveries
            .parents
            .push((TaskId::new(row.id), TaskId::new(parent), result.to_owned()));
    }
    Ok(())
}

/// Inserts children and resumes suspended parents in the originating transaction.
pub(super) async fn finalize_workflow(
    tx: &mut db::DbTransaction<'_>,
    children: Vec<TaskRow>,
    deliveries: Deliveries,
    waits: &[self::WaitWrite],
    conf: &crate::tasks::TaskStoreConf,
    now: DateTime<Utc>,
    batch_size: usize,
) -> Result<Vec<crate::tasks::TaskLane>, TaskRuntimeError> {
    finalize_admitted(
        tx,
        children,
        deliveries,
        waits,
        conf,
        now,
        batch_size,
        None,
        &[],
        &mut Vec::new(),
    )
    .await
}

/// Delivers committed snapshots without a second task-payload read or transaction.
#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_admitted(
    tx: &mut db::DbTransaction<'_>,
    children: Vec<TaskRow>,
    mut deliveries: Deliveries,
    waits: &[self::WaitWrite],
    conf: &crate::tasks::TaskStoreConf,
    now: DateTime<Utc>,
    batch_size: usize,
    mut delivery: Option<(uuid::Uuid, usize)>,
    cached: &[std::sync::Arc<TaskRecord>],
    tasks: &mut Vec<std::sync::Arc<TaskRecord>>,
) -> Result<Vec<crate::tasks::TaskLane>, TaskRuntimeError> {
    let mut lanes = children
        .iter()
        .map(|child| child.lane_name.clone())
        .collect::<HashSet<_>>();
    self::install(tx, waits, batch_size, &mut lanes).await?;
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    let children = super::held::finish_children(tx, children, delivery, now).await?;
    #[cfg(feature = "mysql")]
    let children = {
        let mut children = children;
        children.retain(|child| child.share_role != 2);
        children
    };
    if !children.is_empty() {
        #[cfg(feature = "postgres")]
        super::notify::insert(tx, &children, batch_size, delivery.map(|(node, _)| node)).await?;
        #[cfg(not(feature = "postgres"))]
        {
            if children.iter().any(|child| child.share_role != 0) {
                shared::insert(tx, &children, false).await?;
            } else {
                db::from(DbTaskStore::table())
                    .insert_many(&children)
                    .batch_size(batch_size)
                    .exec(&mut *tx)
                    .await?;
            }
        }
    }
    let topics = std::mem::take(&mut deliveries.topics);
    super::publication::store_changes(tx, topics).await?;
    shared::publish(tx, &mut deliveries, &mut lanes, now).await?;
    resume_parents(
        tx,
        deliveries.parents,
        now,
        batch_size,
        &mut lanes,
        &mut delivery,
        cached,
        tasks,
        conf,
    )
    .await?;
    Ok(conf
        .lanes
        .iter()
        .filter_map(|lane| lanes.contains(lane.lane().as_str()).then_some(lane.lane()))
        .collect())
}

/// Updates only eligible parents using deterministic locks and narrow batched writes.
#[allow(clippy::too_many_arguments)]
async fn resume_parents(
    tx: &mut db::DbTransaction<'_>,
    mut deliveries: Vec<(TaskId, TaskId, String)>,
    now: DateTime<Utc>,
    batch_size: usize,
    lanes: &mut HashSet<String>,
    delivery: &mut Option<(uuid::Uuid, usize)>,
    cached: &[std::sync::Arc<TaskRecord>],
    tasks: &mut Vec<std::sync::Arc<TaskRecord>>,
    conf: &crate::tasks::TaskStoreConf,
) -> Result<(), TaskRuntimeError> {
    // Keep terminal child identity until the locked parent tells us which wait it owns.
    deliveries.sort_by_key(|(_, parent, _)| *parent);
    let mut ids: Vec<_> = deliveries.iter().map(|(_, p, _)| p.into_uuid()).collect();
    ids.dedup();
    for chunk in ids.chunks(batch_size) {
        let mut parents = load_parents(tx, chunk).await?;
        let selects: Vec<_> = parents
            .extract_if(.., |p| p.remaining_completions == super::super::select::TAG)
            .map(|p| (p.id, p.lane_name))
            .collect();
        if !selects.is_empty() {
            super::selection::wake(
                tx,
                selects,
                &deliveries,
                now,
                batch_size,
                lanes,
                conf.max_payload_bytes,
            )
            .await?;
        }
        let joining = parents
            .iter()
            .filter(|parent| parent.remaining_completions > 0)
            .map(|parent| parent.id)
            .collect::<HashSet<_>>();
        let mut invalid = Vec::new();
        for parent in &mut parents {
            let range = delivery_range(&deliveries, TaskId::new(parent.id));
            let count = range.len();
            let Some((_, _, result)) = deliveries.get_mut(range.start) else {
                continue;
            };
            let result = std::mem::take(result);
            deliver(
                parent,
                count,
                result,
                now,
                &mut invalid,
                conf.max_payload_bytes,
            );
            if parent.status == TaskStatus::Pending.as_i16() {
                lanes.insert(parent.lane_name.clone());
            }
        }
        let joins = parents
            .extract_if(.., |parent| joining.contains(&parent.id))
            .collect::<Vec<_>>();
        persist_counters(tx, &joins, batch_size, delivery.map(|(node, _)| node)).await?;
        admit_parents(&mut parents, delivery, cached, tasks, now, conf)?;
        persist_scalar(tx, &parents, batch_size, delivery.map(|(node, _)| node)).await?;
        self::clear(tx, &invalid, batch_size).await?;
    }
    Ok(())
}

/// Finds the terminal evidence for one locked parent without allocating a vector per group.
pub(super) fn delivery_range(
    rows: &[(TaskId, TaskId, String)],
    id: TaskId,
) -> std::ops::Range<usize> {
    rows.partition_point(|(_, parent, _)| *parent < id)
        ..rows.partition_point(|(_, parent, _)| *parent <= id)
}

/// Establishes fresh ownership only for a current, ownerless cached parent checkpoint.
fn admit_parents(
    parents: &mut [ParentWrite],
    delivery: &mut Option<(uuid::Uuid, usize)>,
    cached: &[std::sync::Arc<TaskRecord>],
    tasks: &mut Vec<std::sync::Arc<TaskRecord>>,
    now: DateTime<Utc>,
    conf: &crate::tasks::TaskStoreConf,
) -> Result<(), TaskRuntimeError> {
    let Some((node, remaining)) = delivery else {
        return Ok(());
    };
    let bases = cached
        .iter()
        .map(|record| (record.id.into_uuid(), record))
        .collect::<HashMap<_, _>>();
    for parent in parents.iter_mut() {
        if *remaining == 0
            || parent.kind != 1
            || parent.node_id.is_some()
            || parent.attempts == i32::MAX
            || parent.step_attempts == i32::MAX
        {
            continue;
        }
        let Some(base) = bases.get(&parent.id).filter(|record| {
            crate::tasks::store::transitions::sticky(record, conf)
                && record.node_id.is_none()
                && record.attempts == parent.attempts
                && record.status == TaskStatus::Suspended
                && record.lane == parent.lane_name
        }) else {
            continue;
        };
        let mut record = (***base).clone();
        record.resume_input = parent.resume_input.clone();
        record.ready_at = parent.ready_at;
        crate::tasks::store::transitions::admit(&mut record, *node, now)?;
        parent.status = record.status.as_i16();
        parent.node_id = record.node_id;
        parent.attempts = record.attempts;
        parent.step_attempts = record.step_attempts;
        tasks.push(std::sync::Arc::new(record));
        *remaining -= 1;
    }
    Ok(())
}

/// Calculates scalar or counter delivery using only the authoritative narrow parent row.
fn deliver(
    parent: &mut ParentWrite,
    count: usize,
    result: String,
    now: DateTime<Utc>,
    invalid: &mut Vec<uuid::Uuid>,
    limit: usize,
) {
    if parent.remaining_completions > 0 {
        match i32::try_from(count)
            .ok()
            .and_then(|count| parent.remaining_completions.checked_sub(count))
        {
            Some(remaining) if remaining >= 0 => {
                parent.remaining_completions = remaining;
                if remaining > 0 {
                    return;
                }
            }
            _ => {
                parent.resume_input = Some(crate::tasks::store::transitions::failure(
                    TaskId::new(parent.id),
                    "All completion counter underflow",
                    limit,
                ));
                invalid.push(parent.id);
                parent.remaining_completions = 0;
            }
        }
    } else {
        parent.resume_input = Some(result);
    }
    parent.status = TaskStatus::Pending.as_i16();
    parent.ready_at = Some(now);
    parent.updated_at = now;
}

/// Keeps ordinary single-child parent writes on their original four-column path.
async fn persist_scalar(
    tx: &mut db::DbTransaction<'_>,
    parents: &[ParentWrite],
    batch: usize,
    _origin: Option<uuid::Uuid>,
) -> Result<(), TaskRuntimeError> {
    if parents.is_empty() {
        return Ok(());
    }
    let table = ParentWrite::table();
    use crate::db::queries::ColumnSet as _;
    let mut columns = (
        &table.status,
        &table.resume_input,
        &table.ready_at,
        &table.updated_at,
    )
        .into_column_refs();
    if parents
        .iter()
        .any(|parent| parent.status == TaskStatus::Running.as_i16())
    {
        columns.extend((&table.node_id, &table.attempts, &table.step_attempts).into_column_refs());
    }
    #[cfg(feature = "postgres")]
    if parents
        .iter()
        .any(|parent| super::notify::needs_hint(parent.status, parent.node_id, _origin))
    {
        let mut names = vec!["status", "resume_input", "ready_at", "updated_at"];
        if parents.iter().any(|parent| parent.status == 1) {
            names.extend(["node_id", "attempts", "step_attempts"]);
        }
        super::notify::update(tx, parents, &names, batch).await?;
        return Ok(());
    }
    #[cfg(feature = "mysql")]
    if parents.iter().any(|p| {
        p.resume_input
            .as_ref()
            .is_some_and(|v| v.len() > u16::MAX as usize)
    }) {
        let mut names = vec!["status", "resume_input", "ready_at", "updated_at"];
        if parents
            .iter()
            .any(|p| p.status == TaskStatus::Running.as_i16())
        {
            names.extend(["node_id", "attempts", "step_attempts"]);
        }
        super::queries::wide_update(tx, parents, &names, batch, |p| {
            p.resume_input.as_ref().map_or(0, String::len)
        })
        .await?;
        return Ok(());
    }
    db::from(&table)
        .update_many(parents, columns)
        .batch_size(batch)
        .exec(tx)
        .await?;
    Ok(())
}

/// Active waits write only counters; satisfied waits additionally advance readiness.
async fn persist_counters(
    tx: &mut db::DbTransaction<'_>,
    parents: &[ParentWrite],
    batch: usize,
    _origin: Option<uuid::Uuid>,
) -> Result<(), TaskRuntimeError> {
    let table = ParentWrite::table();
    let (waiting, ready): (Vec<_>, Vec<_>) = parents
        .iter()
        .cloned()
        .partition(|parent| parent.remaining_completions > 0);
    if !waiting.is_empty() {
        db::from(&table)
            .update_many(&waiting, &table.remaining_completions)
            .batch_size(batch)
            .exec(&mut *tx)
            .await?;
    }
    if !ready.is_empty() {
        #[cfg(feature = "postgres")]
        if ready
            .iter()
            .any(|parent| super::notify::needs_hint(parent.status, parent.node_id, _origin))
        {
            super::notify::update(
                tx,
                &ready,
                &[
                    "remaining_completions",
                    "status",
                    "ready_at",
                    "updated_at",
                    "resume_input",
                ],
                batch,
            )
            .await?;
            return Ok(());
        }
        db::from(&table)
            .update_many(
                &ready,
                (
                    &table.remaining_completions,
                    &table.status,
                    &table.ready_at,
                    &table.updated_at,
                    &table.resume_input,
                ),
            )
            .batch_size(batch)
            .exec(tx)
            .await?;
    }
    Ok(())
}

/// Locks only eligible parents, selecting no continuation or original payload columns.
async fn load_parents(
    tx: &mut db::DbTransaction<'_>,
    ids: &[uuid::Uuid],
) -> Result<Vec<ParentWrite>, TaskRuntimeError> {
    let table = DbTaskStore::table();
    let query = db::from(&table)
        .filter(table.id.in_values(ids.to_vec()))
        .filter(table.status.eq(db::val(TaskStatus::Suspended.as_i16())))
        .filter(table.cancelled.eq(db::val(false)))
        .sort(table.id.asc());
    #[cfg(any(feature = "postgres", feature = "mysql"))]
    let query = {
        use crate::db::backend::RowLockExt as _;
        query.for_update()
    };
    Ok(query.all::<ParentWrite>().exec(tx).await?)
}

/// Narrow authoritative wait installation, deferred until after claim selection.
#[derive(db::Model)]
#[table(name = "vyuh_tasks")]
pub(super) struct WaitWrite {
    #[column(primary_key)]
    pub(super) id: uuid::Uuid,
    waiting_children: Option<String>,
    remaining_completions: i32,
    status: i16,
    ready_at: Option<DateTime<Utc>>,
    lane_name: String,
}

impl WaitWrite {
    pub(super) fn select(
        id: uuid::Uuid,
        lane: &str,
        members: &[super::super::select::Member],
    ) -> Result<Self, TaskRuntimeError> {
        Ok(Self {
            id,
            lane_name: lane.into(),
            waiting_children: Some(serde_json::to_string(members)?),
            remaining_completions: super::super::select::TAG,
            status: TaskStatus::Suspended.as_i16(),
            ready_at: None,
        })
    }

    pub(super) fn new(
        id: uuid::Uuid,
        lane: &str,
        children: &[TaskId],
        now: DateTime<Utc>,
    ) -> Result<Self, TaskRuntimeError> {
        Ok(Self {
            id,
            waiting_children: Some(serde_json::to_string(children)?),
            lane_name: lane.into(),
            remaining_completions: children.len() as i32,
            status: if children.is_empty() {
                TaskStatus::Pending
            } else {
                TaskStatus::Suspended
            }
            .as_i16(),
            ready_at: children.is_empty().then_some(now),
        })
    }
}

/// Claim materialization never rewrites application checkpoints or child results.
#[derive(db::Model)]
#[table(name = "vyuh_tasks")]
struct JoinInput {
    #[column(primary_key)]
    id: uuid::Uuid,
    resume_input: Option<String>,
    waiting_children: Option<String>,
    remaining_completions: i32,
}

#[derive(db::Model)]
#[table(name = "vyuh_tasks")]
struct ChildResult {
    #[column(primary_key)]
    id: uuid::Uuid,
    status: i16,
    last_result: Option<String>,
}

#[derive(db::Record)]
struct ClearWait {
    waiting_children: Option<String>,
    remaining_completions: i32,
}

/// Releases only keys belonging to newly allocated children of rejected groups.
#[cfg(feature = "mysql")]
pub(super) async fn release_rejected(
    tx: &mut db::DbTransaction<'_>,
    children: &[TaskRow],
    rejected: &HashSet<TaskId>,
    batch: usize,
) -> Result<(), TaskRuntimeError> {
    let ids = children
        .iter()
        .filter(|row| {
            row.idempotency_key.is_some()
                && row
                    .parent_id
                    .is_some_and(|id| rejected.contains(&TaskId::new(id)))
        })
        .map(|row| row.id)
        .collect::<Vec<_>>();
    let table = DbTaskStore::idempotency_table();
    for chunk in ids.chunks(batch.clamp(1, QUERY_CHUNK_SIZE)) {
        db::from(&table)
            .filter(table.task_id.in_values(chunk.to_vec()))
            .delete()
            .exec(&mut *tx)
            .await?;
    }
    Ok(())
}

/// Installs only accepted waits; empty groups become ready after this turn's claims.
pub(super) async fn install(
    tx: &mut db::DbTransaction<'_>,
    waits: &[WaitWrite],
    batch: usize,
    lanes: &mut HashSet<String>,
) -> Result<(), TaskRuntimeError> {
    if waits.is_empty() {
        return Ok(());
    }
    let table = WaitWrite::table();
    #[cfg(feature = "postgres")]
    if waits.iter().any(|wait| wait.remaining_completions == 0) {
        super::notify::update(
            tx,
            waits,
            &[
                "waiting_children",
                "remaining_completions",
                "status",
                "ready_at",
            ],
            batch,
        )
        .await?;
        lanes.extend(
            waits
                .iter()
                .filter(|wait| wait.remaining_completions == 0)
                .map(|wait| wait.lane_name.clone()),
        );
        return Ok(());
    }
    db::from(&table)
        .update_many(
            waits,
            (
                &table.waiting_children,
                &table.remaining_completions,
                &table.status,
                &table.ready_at,
            ),
        )
        .batch_size(batch)
        .exec(&mut *tx)
        .await?;
    lanes.extend(
        waits
            .iter()
            .filter(|wait| wait.remaining_completions == 0)
            .map(|wait| wait.lane_name.clone()),
    );
    Ok(())
}

/// Clears malformed or terminal waits without reading their ordered membership.
pub(super) async fn clear(
    tx: &mut db::DbTransaction<'_>,
    ids: &[uuid::Uuid],
    batch: usize,
) -> Result<(), TaskRuntimeError> {
    let table = JoinInput::table();
    let patch = ClearWait {
        waiting_children: None,
        remaining_completions: 0,
    };
    for chunk in ids.chunks(batch.clamp(1, QUERY_CHUNK_SIZE)) {
        db::from(&table)
            .filter(table.id.in_values(chunk.to_vec()))
            .update(&patch)
            .exec(&mut *tx)
            .await?;
    }
    Ok(())
}

/// Materializes all selected lanes together; ordinary claims never enter a query here.
pub(super) async fn materialize(
    tx: &mut db::DbTransaction<'_>,
    waits: Vec<(TaskId, String, i32)>,
    poll: &mut TaskPoll,
    batch: usize,
    limit: usize,
) -> Result<(), TaskRuntimeError> {
    if waits.is_empty() {
        return Ok(());
    }
    let mut patches = Vec::with_capacity(waits.len());
    let mut members = Vec::new();
    let mut errors = HashMap::new();
    for (id, json, remaining) in waits {
        let index = patches.len();
        patches.push(JoinInput {
            id: id.into_uuid(),
            resume_input: Some("{\"Ok\":[".into()),
            waiting_children: None,
            remaining_completions: 0,
        });
        match serde_json::from_str::<Vec<TaskId>>(&json) {
            Ok(ids) if remaining == 0 => {
                members.extend(ids.into_iter().map(|child| (index, child)))
            }
            _ => {
                errors.insert(index, "All membership or counter is invalid");
            }
        }
    }
    collect(tx, &members, &mut patches, &mut errors, batch, limit).await?;
    for (index, patch) in patches.iter_mut().enumerate() {
        if let Some(error) = errors.get(&index) {
            patch.resume_input = Some(crate::tasks::store::transitions::failure(
                TaskId::new(patch.id),
                error,
                limit,
            ));
        } else if let Some(buffer) = &mut patch.resume_input {
            buffer.push_str("]}");
        }
    }
    persist_inputs(tx, patches, poll, batch).await
}

/// Bounds loaded child bytes to a query chunk, packing IDs across parent boundaries.
async fn collect(
    tx: &mut db::DbTransaction<'_>,
    members: &[(usize, TaskId)],
    patches: &mut [JoinInput],
    errors: &mut HashMap<usize, &'static str>,
    batch: usize,
    limit: usize,
) -> Result<(), TaskRuntimeError> {
    for chunk in members.chunks(batch.clamp(1, QUERY_CHUNK_SIZE)) {
        let ids = chunk
            .iter()
            .filter(|(index, _)| !errors.contains_key(index))
            .map(|(_, id)| id.into_uuid())
            .collect::<Vec<_>>();
        if ids.is_empty() {
            continue;
        }
        let rows = load_results(tx, ids).await?;
        let mut rows = rows
            .into_iter()
            .map(|row| (row.id, row))
            .collect::<HashMap<_, _>>();
        for (index, id) in chunk {
            if errors.contains_key(index) {
                continue;
            }
            let Some(buffer) = patches
                .get_mut(*index)
                .and_then(|patch| patch.resume_input.as_mut())
            else {
                continue;
            };
            let child = rows.remove(&id.into_uuid());
            let result = child.as_ref().and_then(|row| row.last_result.as_deref());
            if let Err(error) = crate::tasks::store::transitions::append_result(
                buffer,
                result,
                child.is_some(),
                limit,
            ) {
                buffer.clear();
                errors.insert(*index, error);
            }
        }
    }
    Ok(())
}

/// Current reads avoid repeatable-read snapshots and never lock nonterminal members.
async fn load_results(
    tx: &mut db::DbTransaction<'_>,
    ids: Vec<uuid::Uuid>,
) -> Result<Vec<ChildResult>, TaskRuntimeError> {
    let table = DbTaskStore::table();
    let query = db::from(&table)
        .filter(table.id.in_values(ids))
        .filter(table.status.in_values(vec![
            TaskStatus::Succeeded.as_i16(),
            TaskStatus::Failed.as_i16(),
        ]))
        .sort(table.id.asc());
    #[cfg(any(feature = "postgres", feature = "mysql"))]
    let query = {
        use crate::db::backend::RowLockExt as _;
        query.for_update()
    };
    Ok(query.all::<ChildResult>().exec(tx).await?)
}

/// Persists inputs and only then updates operation-local snapshots returned by the store.
async fn persist_inputs(
    tx: &mut db::DbTransaction<'_>,
    patches: Vec<JoinInput>,
    poll: &mut TaskPoll,
    batch: usize,
) -> Result<(), TaskRuntimeError> {
    let table = JoinInput::table();
    #[cfg(feature = "mysql")]
    let wide = patches.iter().any(|p| {
        p.resume_input
            .as_ref()
            .is_some_and(|v| v.len() > u16::MAX as usize)
    });
    #[cfg(not(feature = "mysql"))]
    let wide = false;
    if !wide {
        db::from(&table)
            .update_many(
                &patches,
                (
                    &table.resume_input,
                    &table.waiting_children,
                    &table.remaining_completions,
                ),
            )
            .batch_size(batch)
            .exec(&mut *tx)
            .await?;
    }
    #[cfg(feature = "mysql")]
    if wide {
        super::queries::wide_update(
            tx,
            &patches,
            &["resume_input", "waiting_children", "remaining_completions"],
            batch,
            |p| p.resume_input.as_ref().map_or(0, String::len),
        )
        .await?;
    }
    let mut inputs = patches
        .into_iter()
        .map(|patch| (TaskId::new(patch.id), patch.resume_input))
        .collect::<HashMap<_, _>>();
    for task in poll.lanes.iter_mut().flat_map(|lane| &mut lane.tasks) {
        if let Some(input) = inputs.remove(&task.id) {
            task.resume_input = input;
        }
    }
    Ok(())
}
