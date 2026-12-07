//! Exact-ID reads for the select commit path. No background discovery.

use super::{commit, store::DbTaskStore, workflow};
use super::{model::TaskRow, queries::WRITE_CHUNK_SIZE};
use crate::db::DbSession as _;
use crate::tasks::{TaskCommit, TaskOutcome, TaskStoreConf};
use crate::{
    db,
    tasks::{
        TaskId, TaskRuntimeError,
        store::select::{LIMIT, Member, TAG},
    },
};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::collections::{BTreeMap, HashSet};

#[derive(db::Record)]
struct Membership {
    id: uuid::Uuid,
    remaining_completions: i32,
    waiting_children: Option<String>,
}

/// Reads current metadata of already-locked parents; never trust a caller's old MVCC snapshot.
pub(super) async fn memberships(
    tx: &mut db::DbTransaction<'_>,
    ids: Vec<uuid::Uuid>,
) -> Result<HashMap<TaskId, Vec<Member>>, TaskRuntimeError> {
    let mut found = HashMap::new();
    for row in read::<Membership>(tx, ids, true).await? {
        if row.remaining_completions != TAG {
            continue;
        }
        let entries: Vec<Member> = serde_json::from_str(
            row.waiting_children
                .as_deref()
                .ok_or_else(|| corrupt("missing select membership"))?,
        )?;
        if entries.is_empty()
            || entries.len() > LIMIT
            || entries
                .iter()
                .map(|m| m.id)
                .collect::<std::collections::HashSet<_>>()
                .len()
                != entries.len()
        {
            return Err(corrupt("invalid select membership"));
        }
        found.insert(TaskId::new(row.id), entries);
    }
    Ok(found)
}

/// Reads in canonical ID order. A failed NOWAIT read aborts the whole attempt, not one child.
async fn read<T>(
    tx: &mut db::DbTransaction<'_>,
    mut ids: Vec<uuid::Uuid>,
    lock: bool,
) -> Result<Vec<T>, TaskRuntimeError>
where
    T: db::Record + for<'r> db::sqlx::FromRow<'r, db::Row> + Send + Unpin + 'static,
{
    ids.sort_unstable();
    ids.dedup();
    let mut rows = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(WRITE_CHUNK_SIZE.min(250)) {
        let slots = (1..=chunk.len())
            .map(commit::parameter)
            .collect::<Vec<_>>()
            .join(",");
        let hint = if cfg!(feature = "mysql") {
            " FORCE INDEX (PRIMARY)"
        } else {
            ""
        };
        let locks = if lock && !cfg!(feature = "sqlite") {
            " FOR UPDATE NOWAIT"
        } else {
            ""
        };
        let sql = format!(
            "SELECT {} FROM vyuh_tasks{hint} WHERE id IN ({slots}) ORDER BY id{locks}",
            T::record_column_names().join(",")
        );
        let mut query = db::Statement::raw(&sql);
        for id in chunk {
            query = query.bind(*id);
        }
        rows.extend(tx.fetch_all::<T>(query).await.map_err(|e| {
            if super::shared::nowait_conflict(&e) {
                TaskRuntimeError::from(db::DbError::Serialization {
                    operation: db::DbOperation::FetchAll,
                    source: db::sqlx::Error::Protocol(
                        "Select row lock is busy; retry the transaction".into(),
                    ),
                })
            } else {
                e.into()
            }
        })?);
    }
    Ok(rows)
}

/// The already offered child is terminal. Matching needs its identity, not its payload or result.
#[derive(db::Record)]
struct OfferedIdentity {
    id: uuid::Uuid,
    parent_id: Option<uuid::Uuid>,
    name: String,
    idempotency_key: Option<String>,
    status: i16,
}

/// Read evidence for this transaction only. Only unoffered rows can require lifecycle writes.
struct Originals {
    unoffered: HashMap<TaskId, TaskRow>,
    offered: HashMap<TaskId, OfferedIdentity>,
}

/// Unoffered members can still change. Offered members are immutable terminal rows;
/// the producing selection necessarily committed before its parent's execution was claimed.
async fn members(
    tx: &mut db::DbTransaction<'_>,
    groups: &HashMap<TaskId, Vec<Member>>,
) -> Result<Originals, TaskRuntimeError> {
    let mut locked = Vec::new();
    let mut immutable = Vec::new();
    for m in groups.values().flatten() {
        if m.offered {
            immutable.push(m.id.into_uuid());
        } else {
            locked.push(m.id.into_uuid());
        }
    }
    let unoffered: HashMap<_, _> = read::<TaskRow>(tx, locked, true)
        .await?
        .into_iter()
        .map(|r| (TaskId::new(r.id), r))
        .collect();
    let offered: HashMap<_, _> = read::<OfferedIdentity>(tx, immutable, false)
        .await?
        .into_iter()
        .map(|r| (TaskId::new(r.id), r))
        .collect();
    for (parent, members) in groups {
        for m in members {
            let owner = Some(parent.into_uuid());
            let valid = if m.offered {
                offered
                    .get(&m.id)
                    .is_some_and(|r| r.parent_id == owner && matches!(r.status, 3 | 4))
            } else {
                unoffered.get(&m.id).is_some_and(|r| r.parent_id == owner)
            };
            if !valid {
                return Err(corrupt("missing or invalid select child"));
            }
        }
    }
    Ok(Originals { unoffered, offered })
}

fn corrupt(message: &str) -> TaskRuntimeError {
    TaskRuntimeError::TaskExecutionError(message.into())
}

#[cfg(all(test, feature = "migrations", feature = "test-support"))]
#[path = "tests/selection.rs"]
mod tests;

/// Stages only the accepted selection path. Ancestors reserve their replacements before
/// any dropped child can reserve keys or mutate its own group. All rounds share one transaction.
pub(super) async fn stage(
    store: &DbTaskStore,
    tx: &mut db::DbTransaction<'_>,
    rows: Vec<TaskRow>,
    mut commands: HashMap<TaskId, &TaskCommit>,
    conf: &TaskStoreConf,
    now: DateTime<Utc>,
) -> Result<commit::Staged, TaskRuntimeError> {
    let ids: Vec<_> = rows
        .iter()
        .filter(|r| !r.cancelled && commands[&TaskId::new(r.id)].from_select())
        .map(|r| r.id)
        .collect();
    let expected = ids.len();
    let old = memberships(tx, ids).await?;
    if old.len() != expected {
        return Err(corrupt("select execution is missing its durable group"));
    }
    let originals = members(tx, &old).await?;
    let mut pending: BTreeMap<_, _> = rows.into_iter().map(|r| (TaskId::new(r.id), r)).collect();
    let mut forced = HashSet::new();
    let mut obsolete = HashSet::new();
    let (mut children, mut waits, mut tasks, mut rejected) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut evidence = workflow::Deliveries::default();
    while !pending.is_empty() {
        let ready = frontier(&pending, &old)?;
        let mut round = Vec::with_capacity(ready.len());
        let mut replacements = HashMap::new();
        let mut selections = HashMap::new();
        let mut effective = HashMap::new();
        for id in ready {
            let mut row = pending
                .remove(&id)
                .ok_or_else(|| corrupt("missing select decision"))?;
            let source = commands.remove(&id);
            if forced.remove(&id) {
                if source.is_some_and(|c| !c.is_cancel()) {
                    rejected.push(id);
                }
                row.cancelled = true;
                // Non-cascading regular cancellation clears any nested wait.
                if row.kind == 1 {
                    row.remaining_completions = TAG;
                }
                replacements.insert(id, TaskCommit::Cancel { task_id: id });
            } else {
                let command = source.ok_or_else(|| corrupt("missing fenced select command"))?;
                if !row.cancelled && matches!(command.outcome(), Some(TaskOutcome::Select { .. })) {
                    let (replacement, group) =
                        normalize(command, &row, old.get(&id), &originals, conf)?;
                    replacements.insert(id, replacement);
                    if let Some(group) = group {
                        selections.insert(id, group);
                    }
                } else {
                    effective.insert(id, command);
                }
            }
            round.push(row);
        }
        effective.extend(replacements.iter().map(|(id, c)| (*id, c)));
        let (created, mut installs) = store
            .stage_round::<true>(tx, &mut round, &mut effective, conf, now, &mut evidence)
            .await?;
        children.extend(created);
        installs.retain(|w| !selections.contains_key(&TaskId::new(w.id)));
        let mut clear = Vec::new();
        let mut open = HashSet::new();
        for row in &round {
            let id = TaskId::new(row.id);
            let next = selections
                .remove(&id)
                .filter(|_| row.status == 2 && !row.cancelled);
            if next.is_some() {
                open.insert(id);
            }
            if settle_group(
                row,
                old.get(&id),
                next.as_deref(),
                &originals,
                &mut pending,
                &mut forced,
                &mut obsolete,
                &mut evidence,
                &mut installs,
            )? {
                clear.push(row.id);
            }
        }
        workflow::clear(tx, &clear, WRITE_CHUNK_SIZE).await?;
        waits.extend(installs);
        // An open select is claimed through the DB only; never put its checkpoint in the sticky cache.
        round.retain(|r| !open.contains(&TaskId::new(r.id)));
        tasks.extend(commit::flow_records(round)?);
    }
    evidence
        .parents
        .retain(|(child, parent, _)| !obsolete.contains(&(*parent, *child)));
    rejected.extend(commands.into_keys());
    Ok((children, evidence, waits, rejected, tasks))
}

/// Returns a deterministic reservation round. Only a pending selecting ancestor can suppress a child.
fn frontier(
    pending: &BTreeMap<TaskId, TaskRow>,
    old: &HashMap<TaskId, Vec<Member>>,
) -> Result<Vec<TaskId>, TaskRuntimeError> {
    let ready: Vec<_> = pending
        .iter()
        .filter(|(id, r)| {
            !r.parent_id.map(TaskId::new).is_some_and(|p| {
                pending.contains_key(&p)
                    && old
                        .get(&p)
                        .is_some_and(|ms| ms.iter().any(|m| m.id == **id))
            })
        })
        .map(|(id, _)| *id)
        .collect();
    if ready.is_empty() {
        return Err(corrupt("cyclic select membership"));
    }
    Ok(ready)
}

/// Closes only omitted members, using the result of the parent's already-fenced decision.
#[allow(clippy::too_many_arguments)]
fn settle_group(
    row: &TaskRow,
    before: Option<&Vec<Member>>,
    next: Option<&[Member]>,
    originals: &Originals,
    pending: &mut BTreeMap<TaskId, TaskRow>,
    forced: &mut HashSet<TaskId>,
    obsolete: &mut HashSet<(TaskId, TaskId)>,
    evidence: &mut workflow::Deliveries,
    installs: &mut Vec<workflow::WaitWrite>,
) -> Result<bool, TaskRuntimeError> {
    let id = TaskId::new(row.id);
    if !row.cancelled
        && let Some(before) = before
    {
        for m in before {
            if m.offered {
                continue;
            }
            let child = originals
                .unoffered
                .get(&m.id)
                .ok_or_else(|| corrupt("missing original select member"))?;
            if next
                .as_ref()
                .is_some_and(|group| group.iter().any(|n| n.id == m.id))
            {
                if !m.offered && matches!(child.status, 3 | 4) {
                    workflow::queue_delivery(child, evidence)?;
                }
            } else {
                obsolete.insert((id, m.id));
                if !matches!(child.status, 3 | 4) {
                    pending.entry(m.id).or_insert_with(|| child.clone());
                    forced.insert(m.id);
                }
            }
        }
        if next.is_none() {
            return Ok(true);
        }
    }
    if let Some(group) = next {
        installs.push(workflow::WaitWrite::select(row.id, &row.lane_name, group)?);
    }
    Ok(false)
}

/// Validates the complete declaration, then hands only fresh writes to normal group arbitration.
fn normalize(
    source: &TaskCommit,
    row: &TaskRow,
    previous: Option<&Vec<Member>>,
    originals: &Originals,
    conf: &TaskStoreConf,
) -> Result<(TaskCommit, Option<Vec<Member>>), TaskRuntimeError> {
    let Some(TaskOutcome::Select { state, children }) = source.outcome() else {
        return Err(corrupt("expected select declaration"));
    };
    let prepare = || {
        if row.kind != 1 {
            return Err(TaskRuntimeError::InvalidOptions(
                "Work tasks cannot select".into(),
            ));
        }
        super::super::transitions::validate_group(children, conf)?;
        let identities = previous
            .into_iter()
            .flatten()
            .map(|m| {
                let identity = if m.offered {
                    originals
                        .offered
                        .get(&m.id)
                        .map(|r| (&r.name, &r.idempotency_key))
                } else {
                    originals
                        .unoffered
                        .get(&m.id)
                        .map(|r| (&r.name, &r.idempotency_key))
                };
                let (name, key) = identity.ok_or_else(|| corrupt("missing select identity"))?;
                Ok((*m, name.as_str(), key.as_deref()))
            })
            .collect::<Result<Vec<_>, TaskRuntimeError>>()?;
        super::super::select::reconcile(identities, children, conf.max_all_children)
    };
    let (outcome, members) = match prepare() {
        Ok((group, fresh, _)) => (
            TaskOutcome::All {
                state: state.clone(),
                children: fresh.into_iter().cloned().collect(),
            },
            Some(group),
        ),
        Err(e @ TaskRuntimeError::InvalidOptions(_)) => (TaskOutcome::fail(e.to_string()), None),
        Err(e) => return Err(e),
    };
    let TaskCommit::Outcome {
        from_select,
        fanout_bytes,
        node_id,
        attempts,
        task_id,
        lane,
        owner_token,
        ..
    } = source
    else {
        return Err(corrupt("expected fenced decision"));
    };
    Ok((
        TaskCommit::Outcome {
            from_select: *from_select,
            fanout_bytes: *fanout_bytes,
            node_id: *node_id,
            attempts: *attempts,
            task_id: *task_id,
            lane: *lane,
            owner_token: owner_token.clone(),
            outcome,
        },
        members,
    ))
}

/// One atomic update installs both the offered bit and its corresponding resume envelope.
#[derive(db::Model)]
#[table(name = "vyuh_tasks")]
struct Winner {
    #[column(primary_key)]
    id: uuid::Uuid,
    waiting_children: String,
    resume_input: String,
    status: i16,
    ready_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

/// Elects only from this transaction's terminal evidence. No siblings are read to wake a parent.
pub(super) async fn wake(
    tx: &mut db::DbTransaction<'_>,
    parents: Vec<(uuid::Uuid, String)>,
    evidence: &[(TaskId, TaskId, String)],
    now: chrono::DateTime<chrono::Utc>,
    batch: usize,
    lanes: &mut std::collections::HashSet<String>,
    limit: usize,
) -> Result<(), TaskRuntimeError> {
    let groups = memberships(tx, parents.iter().map(|(id, _)| *id).collect()).await?;
    let mut winners = Vec::new();
    let mut groups = groups;
    for (id, lane) in parents {
        let parent = TaskId::new(id);
        let mut group = groups
            .remove(&parent)
            .ok_or_else(|| corrupt("missing locked selection"))?;
        let range = super::workflow::delivery_range(evidence, parent);
        let outcomes: HashMap<_, _> = evidence[range]
            .iter()
            .map(|(id, _, value)| (*id, value.as_str()))
            .collect();
        let Some(value) = super::super::select::offer(parent, &mut group, limit, |child| {
            outcomes
                .get(&child)
                .map(|v| (crate::tasks::TaskStatus::Succeeded, Some(*v)))
        })?
        else {
            continue;
        };
        lanes.insert(lane);
        winners.push(Winner {
            id,
            waiting_children: serde_json::to_string(&group)?,
            resume_input: value,
            status: 0,
            ready_at: now,
            updated_at: now,
        });
    }
    if !winners.is_empty() {
        #[cfg(feature = "postgres")]
        super::notify::update(
            tx,
            &winners,
            &[
                "waiting_children",
                "resume_input",
                "status",
                "ready_at",
                "updated_at",
            ],
            batch,
        )
        .await?;
        #[cfg(feature = "mysql")]
        if winners.iter().any(|r| {
            r.resume_input.len() > u16::MAX as usize || r.waiting_children.len() > u16::MAX as usize
        }) {
            super::queries::wide_update(
                tx,
                &winners,
                &[
                    "waiting_children",
                    "resume_input",
                    "status",
                    "ready_at",
                    "updated_at",
                ],
                batch,
                |r| r.resume_input.len() + r.waiting_children.len(),
            )
            .await?;
            return Ok(());
        }
        #[cfg(not(feature = "postgres"))]
        {
            use crate::db::Model as _;
            let table = Winner::table();
            db::from(&table)
                .update_many(
                    &winners,
                    (
                        &table.waiting_children,
                        &table.resume_input,
                        &table.status,
                        &table.ready_at,
                        &table.updated_at,
                    ),
                )
                .batch_size(batch)
                .exec(tx)
                .await?;
        }
    }
    Ok(())
}
