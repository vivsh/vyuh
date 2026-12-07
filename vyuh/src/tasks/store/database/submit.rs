//! Batched submission preparation and idempotency arbitration.
use super::store::DbTaskStore;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use chrono::{DateTime, Utc};

use crate::{
    db,
    tasks::{
        ScheduledTaskWrite, TaskId, TaskReceipt, TaskRecord, TaskRuntimeError, TaskStatus,
        TaskWrite,
    },
};

use super::{
    model::{TaskIdempotencyRow, TaskRow, TaskSchedulePatch, TaskScheduleRow},
    queries::add_time,
};

use super::commit::chrono_duration;
use super::queries::statement_now;

#[cfg(all(test, any(feature = "postgres", feature = "sqlite")))]
#[path = "tests/submit.rs"]
mod tests;

#[cfg(all(test, feature = "migrations", feature = "test-support"))]
#[path = "tests/submit_tx.rs"]
pub(super) mod tx_tests;

impl DbTaskStore {
    /// Stages ownerless tasks in the caller's transaction without local delivery.
    pub(crate) async fn store_tasks_tx(
        &self,
        tx: &mut db::DbTransaction<'_>,
        writes: Vec<TaskWrite>,
    ) -> Result<Vec<TaskReceipt>, TaskRuntimeError> {
        validate_write_lanes(self, &writes)?;
        let now = statement_now(tx).await?;
        let (receipts, _) = self.store_writes_tx(tx, writes, now, None).await?;
        Ok(receipts)
    }

    /// Executes an independent submission or control transaction.
    pub(super) async fn store_tasks_impl(
        &self,
        writes: Vec<TaskWrite>,
    ) -> Result<Vec<TaskReceipt>, TaskRuntimeError> {
        if writes.is_empty() {
            return Ok(Vec::new());
        }
        validate_write_lanes(self, &writes)?;
        let mut transaction = self.pool.begin().await?;
        let now = statement_now(&mut transaction).await?;
        let result = self
            .store_writes_tx(&mut transaction, writes, now, None)
            .await;
        let (receipts, _) = finish_submission(transaction, result).await?;
        Ok(receipts)
    }
    /// Executes an independent submission or control transaction.
    pub(super) async fn store_scheduled_impl(
        &self,
        scheduled: ScheduledTaskWrite,
    ) -> Result<Option<TaskReceipt>, TaskRuntimeError> {
        validate_write_lanes(self, std::slice::from_ref(&scheduled.write))?;
        let mut transaction = self.pool.begin().await?;
        let now = statement_now(&mut transaction).await?;
        let row = schedule_row(&scheduled.name, scheduled.occurrence, now)?;
        insert_schedule_if_missing(&mut transaction, &row).await?;
        let cursor = load_schedule_for_update(&mut transaction, &scheduled.name).await?;
        let cursor = cursor.ok_or_else(|| {
            TaskRuntimeError::TaskExecutionError("scheduled task cursor was not stored".into())
        })?;
        if cursor.last_submitted_at >= scheduled.occurrence {
            transaction.commit().await?;
            return Ok(None);
        }
        let (mut receipts, _) = self
            .store_writes_tx(&mut transaction, vec![scheduled.write], now, None)
            .await?;
        let receipt = receipts.pop().ok_or_else(|| {
            TaskRuntimeError::TaskExecutionError(
                "scheduled task submission omitted a receipt".into(),
            )
        })?;
        let cursor = now.max(scheduled.occurrence);
        update_schedule_cursor(&mut transaction, &scheduled.name, cursor, now).await?;
        transaction.commit().await?;
        Ok(Some(receipt))
    }

    /// Shares insertion/idempotency work with ordinary submission, publishing only after commit.
    pub(super) async fn store_admitted_impl(
        &self,
        writes: Vec<TaskWrite>,
        node: &uuid::Uuid,
        limit: usize,
    ) -> Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError> {
        validate_write_lanes(self, &writes)?;
        let mut transaction = self.pool.begin().await?;
        let now = statement_now(&mut transaction).await?;
        let result = self
            .store_writes_tx(&mut transaction, writes, now, Some((*node, limit)))
            .await;
        finish_submission(transaction, result).await
    }

    /// Persists subscribers without admitting them, and reuses ordinary publisher placement.
    async fn store_shared(
        &self,
        tx: &mut db::DbTransaction<'_>,
        writes: Vec<TaskWrite>,
        now: DateTime<Utc>,
        delivery: Option<(uuid::Uuid, usize)>,
    ) -> Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError> {
        let super::shared::Resolved {
            mut rows,
            receipts,
            topics,
            ..
        } = super::shared::resolve(tx, writes, now, &mut 0).await?;
        let tasks = self.admit_rows(&mut rows, delivery, now)?;
        #[cfg(any(feature = "postgres", feature = "sqlite"))]
        let rows = {
            super::held::promote(
                tx,
                tasks.iter().map(|record| record.id.into_uuid()).collect(),
                delivery.map(|value| value.0).unwrap_or_default(),
                now,
            )
            .await?;
            #[cfg(feature = "postgres")]
            super::notify::pending(tx, &rows).await?;
            rows.into_iter()
                .filter(|row| row.share_role == 2 || row.idempotency_key.is_none())
                .collect::<Vec<_>>()
        };
        super::shared::insert(tx, &rows, false).await?;
        super::publication::store_changes(tx, topics).await?;
        Ok((receipts, tasks))
    }
    /// Executes an independent submission or control transaction.
    pub(super) async fn schedule_snapshot_impl(
        &self,
        names: &[String],
    ) -> Result<crate::tasks::TaskScheduleSnapshot, TaskRuntimeError> {
        let mut transaction = self.pool.begin().await?;
        let now = statement_now(&mut transaction).await?;
        if names.is_empty() {
            transaction.commit().await?;
            return Ok(crate::tasks::TaskScheduleSnapshot {
                now,
                cursors: HashMap::new(),
            });
        }
        let table = Self::schedule_table();
        let rows = db::from(&table)
            .filter(table.name.in_values(names.to_vec()))
            .all::<TaskScheduleRow>()
            .exec(&mut transaction)
            .await?;
        transaction.commit().await?;
        Ok(crate::tasks::TaskScheduleSnapshot {
            now,
            cursors: rows
                .into_iter()
                .map(|row| (row.name, row.last_submitted_at))
                .collect(),
        })
    }
}

/// A known shared conflict must release reservation locks before it is reported retryable.
async fn finish_submission<T>(
    tx: db::DbTransaction<'_>,
    result: Result<T, TaskRuntimeError>,
) -> Result<T, TaskRuntimeError> {
    if result.as_ref().is_err_and(super::shared::is_contention) {
        tx.rollback().await?;
        return result;
    }
    let result = result?;
    tx.commit().await?;
    Ok(result)
}

impl DbTaskStore {
    /// Resolves idempotency and inserts task rows inside an existing transaction.
    async fn store_writes_tx(
        &self,
        transaction: &mut db::DbTransaction<'_>,
        writes: Vec<TaskWrite>,
        now: DateTime<Utc>,
        delivery: Option<(uuid::Uuid, usize)>,
    ) -> Result<(Vec<TaskReceipt>, Vec<TaskRecord>), TaskRuntimeError> {
        if writes.first().is_some_and(|write| {
            write.record.share_role == crate::tasks::models::ShareRole::Publisher
        }) {
            return self.store_shared(transaction, writes, now, delivery).await;
        }
        #[cfg(any(feature = "postgres", feature = "sqlite"))]
        if writes
            .iter()
            .any(|write| write.record.idempotency_key.is_some())
        {
            return super::held::submit(self, transaction, writes, now, delivery).await;
        }
        let (prepared, key_rows) = prepare_writes(writes, now)?;
        upsert_key_owners(transaction, &key_rows, super::queries::WRITE_CHUNK_SIZE).await?;
        #[cfg(feature = "mysql")]
        let (mut rows, receipts) = {
            let reserved = load_reserved_tasks(transaction, &key_rows).await?;
            resolve_reserved_writes(prepared, &reserved)
        };
        #[cfg(not(feature = "mysql"))]
        let (mut rows, receipts) = {
            let owners = load_key_owners(transaction, &key_rows).await?;
            resolve_writes(prepared, owners)?
        };
        let tasks = self.admit_rows(&mut rows, delivery, now)?;
        if !rows.is_empty() {
            #[cfg(feature = "postgres")]
            super::notify::insert(
                transaction,
                &rows,
                super::queries::WRITE_CHUNK_SIZE,
                delivery.map(|(node, _)| node),
            )
            .await?;
            #[cfg(not(feature = "postgres"))]
            {
                let table = Self::table();
                db::from(&table)
                    .insert_many(&rows)
                    .batch_size(super::queries::WRITE_CHUNK_SIZE)
                    .exec(transaction)
                    .await?;
            }
        }
        Ok((receipts, tasks))
    }

    /// Assigns only newly inserted, immediately eligible rows to reserved local capacity.
    pub(super) fn admit_rows(
        &self,
        rows: &mut [TaskRow],
        delivery: Option<(uuid::Uuid, usize)>,
        now: DateTime<Utc>,
    ) -> Result<Vec<TaskRecord>, TaskRuntimeError> {
        let Some((node, mut remaining)) = delivery else {
            return Ok(Vec::new());
        };
        let mut tasks = Vec::new();
        for row in rows {
            if remaining == 0 {
                break;
            }
            let mut record = TaskRecord::try_from(row.clone())?;
            if !self.directly_eligible(&record, now) {
                continue;
            }
            crate::tasks::store::transitions::admit(&mut record, node, now)?;
            *row = TaskRow::from(record.clone());
            tasks.push(record);
            remaining -= 1;
        }
        Ok(tasks)
    }

    fn directly_eligible(&self, record: &TaskRecord, now: DateTime<Utc>) -> bool {
        record.node_id.is_none()
            && (record.parent_id.is_none()
                || crate::tasks::store::transitions::sticky(record, &self.runtime_conf))
            && crate::tasks::store::transitions::direct(record, &self.runtime_conf, now)
    }

    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    /// Only a tentative keyed admission can vacate a slot for a later eligible row.
    pub(super) fn admission_backfill(
        &self,
        rows: &[TaskRow],
        admitted: &[TaskRecord],
        delivery: Option<(uuid::Uuid, usize)>,
        now: DateTime<Utc>,
    ) -> Result<bool, TaskRuntimeError> {
        if !delivery.is_some_and(|(_, limit)| limit == admitted.len())
            || !admitted.iter().any(|task| task.idempotency_key.is_some())
        {
            return Ok(false);
        }
        for row in rows
            .iter()
            .filter(|row| row.status == TaskStatus::Pending.as_i16())
        {
            if self.directly_eligible(&TaskRecord::try_from(row.clone())?, now) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub(super) type OwnerKey = (String, String);

pub(super) struct PreparedWrite {
    pub(super) write: TaskWrite,
    pub(super) owner_key: Option<OwnerKey>,
}

/// Normalizes store-relative timestamps and unique key candidates before mutation.
pub(super) fn prepare_writes(
    writes: Vec<TaskWrite>,
    now: DateTime<Utc>,
) -> Result<(Vec<PreparedWrite>, Vec<TaskIdempotencyRow>), TaskRuntimeError> {
    let mut prepared = Vec::with_capacity(writes.len());
    let mut key_rows = Vec::new();
    let mut unique = HashSet::new();
    for mut write in writes {
        normalize_write(&mut write, now)?;
        let owner_key = write
            .record
            .idempotency_key
            .as_ref()
            .map(|key| (write.record.name.clone(), key.clone()));
        if let Some(key) = &owner_key
            && unique.insert(key.clone())
        {
            key_rows.push(key_row(&write.record, key.1.clone(), now)?);
        }
        prepared.push(PreparedWrite { write, owner_key });
    }
    Ok((prepared, key_rows))
}

pub(super) fn normalize_write(
    write: &mut TaskWrite,
    now: DateTime<Utc>,
) -> Result<(), TaskRuntimeError> {
    write.record.created_at = now;
    write.record.updated_at = now;
    write.record.ready_at = Some(match write.initial_delay {
        Some(delay) => add_time(now, chrono_duration(delay)?, "task initial delay")?,
        None => now,
    });
    Ok(())
}

/// Rejects low-level writes that bypass the typed client's lane validation.
pub(super) fn validate_write_lanes(
    store: &DbTaskStore,
    writes: &[TaskWrite],
) -> Result<(), TaskRuntimeError> {
    let conf = &store.runtime_conf;
    for write in writes {
        let lane = &write.record.lane;
        let configured = conf.lanes.iter().any(|entry| entry.lane().as_str() == lane);
        if !configured {
            return Err(TaskRuntimeError::UnknownLane(lane.clone()));
        }
        let handler = &write.record.name;
        if !conf.handlers.iter().any(|(name, _)| name == handler) {
            return Err(TaskRuntimeError::TaskNotFound(handler.clone()));
        }
    }
    Ok(())
}

/// Validates one persisted lane name against initialized durable policy.
pub(super) fn require_runtime_lane(
    store: &DbTaskStore,
    lane: &str,
) -> Result<(), TaskRuntimeError> {
    let configured = store
        .runtime_conf
        .lanes
        .iter()
        .any(|entry| entry.lane().as_str() == lane);
    configured
        .then_some(())
        .ok_or_else(|| TaskRuntimeError::UnknownLane(lane.into()))
}

/// Removes one bounded maintenance batch of expired idempotency archives.
pub(super) async fn delete_expired_owners(
    transaction: &mut db::DbTransaction<'_>,
    now: DateTime<Utc>,
    limit: usize,
) -> Result<(), TaskRuntimeError> {
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    return super::held::sweep(transaction, now, limit).await;
    #[cfg(feature = "mysql")]
    {
        let table = DbTaskStore::idempotency_table();
        let expired = db::from(&table)
            .filter(table.expires_at.lte(db::val(Some(now))))
            .sort(table.expires_at.asc())
            .slice::<TaskIdempotencyRow>(0, limit)
            .exec(&mut *transaction)
            .await?;
        let ids = expired.into_iter().map(|row| row.id).collect::<Vec<_>>();
        delete_expired_owner_ids(transaction, ids, now).await
    }
}

/// Rechecks expiry at deletion so a stale sweep cannot remove a renewed reservation.
#[cfg(feature = "mysql")]
async fn delete_expired_owner_ids(
    transaction: &mut db::DbTransaction<'_>,
    ids: Vec<uuid::Uuid>,
    now: DateTime<Utc>,
) -> Result<(), TaskRuntimeError> {
    if ids.is_empty() {
        return Ok(());
    }
    let table = DbTaskStore::idempotency_table();
    db::from(&table)
        .filter(table.id.in_values(ids))
        .filter(table.expires_at.lte(db::val(Some(now))))
        .delete()
        .exec(transaction)
        .await?;
    Ok(())
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// Locks all active source-lane rows before checking whether work drained.
pub(super) async fn load_active_lane_for_update(
    transaction: &mut db::DbTransaction<'_>,
    lane: &str,
) -> Result<Vec<TaskRow>, TaskRuntimeError> {
    use crate::db::backend::RowLockExt as _;
    load_active_lane_scope(lane)
        .for_update()
        .all::<TaskRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}

#[cfg(feature = "sqlite")]
/// Loads active source-lane rows inside SQLite's serial write transaction.
pub(super) async fn load_active_lane_for_update(
    transaction: &mut db::DbTransaction<'_>,
    lane: &str,
) -> Result<Vec<TaskRow>, TaskRuntimeError> {
    load_active_lane_scope(lane)
        .all::<TaskRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}

/// Selects every non-terminal row that must move as one lane lifecycle unit.
pub(super) fn load_active_lane_scope(lane: &str) -> db::queries::QueryScope {
    let table = DbTaskStore::table();
    let statuses = [
        TaskStatus::Pending.as_i16(),
        TaskStatus::Running.as_i16(),
        TaskStatus::Suspended.as_i16(),
    ];
    db::from(&table)
        .filter(table.lane_name.eq(db::val(lane.to_string())))
        .filter(table.status.in_values(statuses))
}

/// Resolves every prepared intent against the owner snapshot in input order.
#[cfg(not(feature = "mysql"))]
pub(super) fn resolve_writes(
    prepared: Vec<PreparedWrite>,
    owners: Vec<TaskIdempotencyRow>,
) -> Result<(Vec<TaskRow>, Vec<TaskReceipt>), TaskRuntimeError> {
    let owners = owners
        .into_iter()
        .map(|owner| ((owner.task_name.clone(), owner.key_value.clone()), owner))
        .collect::<HashMap<_, _>>();
    let mut rows = Vec::with_capacity(prepared.len());
    let mut receipts = Vec::with_capacity(prepared.len());
    for prepared in prepared {
        let task_id = prepared.write.record.id;
        let receipt = match prepared.owner_key {
            None => TaskReceipt::Queued(task_id),
            Some(key) => resolve_owner(owners.get(&key), task_id)?,
        };
        if matches!(receipt, TaskReceipt::Queued(_)) {
            rows.push(TaskRow::from(prepared.write.record));
        }
        receipts.push(receipt);
    }
    Ok((rows, receipts))
}

/// Projects only the task identity from a successfully inserted reservation.
#[cfg(feature = "mysql")]
#[derive(db::Record)]
#[table(name = "vyuh_task_idempotency")]
struct ReservedTask {
    task_id: uuid::Uuid,
}

/// Reads this submission's own inserts, skipping existing owners on conflict.
#[cfg(feature = "mysql")]
async fn load_reserved_tasks(
    transaction: &mut db::DbTransaction<'_>,
    candidates: &[TaskIdempotencyRow],
) -> Result<HashSet<uuid::Uuid>, TaskRuntimeError> {
    if candidates.is_empty() {
        return Ok(HashSet::new());
    }
    // A duplicate-key upsert updates the old row's timestamp, not its primary
    // key. A consistent read sees our own inserts even with an older snapshot.
    let table = DbTaskStore::idempotency_table();
    let ids = candidates.iter().map(|row| row.id).collect::<Vec<_>>();
    let rows = db::from(&table)
        .filter(table.id.in_values(ids))
        .all::<ReservedTask>()
        .exec(transaction)
        .await?;
    Ok(rows.into_iter().map(|row| row.task_id).collect())
}

/// Admits all unkeyed writes and only newly reserved keyed writes, in input order.
#[cfg(feature = "mysql")]
fn resolve_reserved_writes(
    prepared: Vec<PreparedWrite>,
    reserved: &HashSet<uuid::Uuid>,
) -> (Vec<TaskRow>, Vec<TaskReceipt>) {
    let mut rows = Vec::with_capacity(prepared.len());
    let mut receipts = Vec::with_capacity(prepared.len());
    for prepared in prepared {
        let record = prepared.write.record;
        if prepared.owner_key.is_none() || reserved.contains(&record.id.into_uuid()) {
            receipts.push(TaskReceipt::Queued(record.id));
            rows.push(TaskRow::from(record));
        } else {
            receipts.push(TaskReceipt::KeyHeld);
        }
    }
    (rows, receipts)
}

pub(super) fn resolve_owner(
    owner: Option<&TaskIdempotencyRow>,
    task_id: TaskId,
) -> Result<TaskReceipt, TaskRuntimeError> {
    let owner = owner.ok_or_else(|| {
        TaskRuntimeError::TaskExecutionError("idempotency owner was not stored".into())
    })?;
    if owner.task_id == task_id.into_uuid() {
        return Ok(TaskReceipt::Queued(task_id));
    }
    Ok(TaskReceipt::KeyHeld)
}

/// Builds the handler-scoped owner row for one keyed task intent.
pub(super) fn key_row(
    record: &TaskRecord,
    key: String,
    now: DateTime<Utc>,
) -> Result<TaskIdempotencyRow, TaskRuntimeError> {
    let fingerprint = record.idempotency_fingerprint.clone().ok_or_else(|| {
        TaskRuntimeError::TaskExecutionError("idempotent task is missing its fingerprint".into())
    })?;
    Ok(TaskIdempotencyRow {
        id: uuid::Uuid::now_v7(),
        task_name: record.name.clone(),
        key_value: key,
        fingerprint,
        task_id: record.id.into_uuid(),
        expires_at: None,
        created_at: now,
        updated_at: now,
    })
}

/// Claims every previously unused key in one bounded write operation.
pub(super) async fn upsert_key_owners(
    transaction: &mut db::DbTransaction<'_>,
    rows: &[TaskIdempotencyRow],
    batch_size: usize,
) -> Result<(), TaskRuntimeError> {
    if rows.is_empty() {
        return Ok(());
    }
    let table = DbTaskStore::idempotency_table();
    db::from(&table)
        .upsert_many(rows, (&table.task_name, &table.key_value))
        .update_only(&table.updated_at)
        .batch_size(batch_size)
        .exec(transaction)
        .await?;
    Ok(())
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// Locks all potentially matching key owners in one deterministic query.
pub(super) async fn load_key_owners(
    transaction: &mut db::DbTransaction<'_>,
    rows: &[TaskIdempotencyRow],
) -> Result<Vec<TaskIdempotencyRow>, TaskRuntimeError> {
    use crate::db::backend::RowLockExt as _;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    owner_scope(rows)?
        .sort(DbTaskStore::idempotency_table().id.asc())
        .for_update()
        .all::<TaskIdempotencyRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}

#[cfg(feature = "sqlite")]
/// Loads all key owners inside SQLite's serial write transaction.
pub(super) async fn load_key_owners(
    transaction: &mut db::DbTransaction<'_>,
    rows: &[TaskIdempotencyRow],
) -> Result<Vec<TaskIdempotencyRow>, TaskRuntimeError> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    owner_scope(rows)?
        .sort(DbTaskStore::idempotency_table().id.asc())
        .all::<TaskIdempotencyRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}

pub(super) fn owner_scope(
    rows: &[TaskIdempotencyRow],
) -> Result<db::queries::QueryScope, TaskRuntimeError> {
    let table = DbTaskStore::idempotency_table();
    let predicate = owner_predicate(&table, rows).ok_or_else(|| {
        TaskRuntimeError::TaskExecutionError("idempotency owner set is empty".into())
    })?;
    Ok(db::from(&table).filter(predicate))
}

/// Keeps the common single-handler lookup flat and preserves exact handler/key pairs.
fn owner_predicate(
    table: &db::queries::ModelTable<TaskIdempotencyRow>,
    rows: &[TaskIdempotencyRow],
) -> Option<db::queries::Predicate> {
    let (first, rest) = rows.split_first()?;
    if rest.is_empty() {
        return Some(
            table
                .task_name
                .eq(db::val(first.task_name.clone()))
                .and(table.key_value.eq(db::val(first.key_value.clone()))),
        );
    }
    if rest.iter().all(|row| row.task_name == first.task_name) {
        return Some(
            table.task_name.eq(db::val(first.task_name.clone())).and(
                table
                    .key_value
                    .in_values(rows.iter().map(|row| row.key_value.clone())),
            ),
        );
    }

    let mut keys_by_handler = BTreeMap::<&str, Vec<String>>::new();
    for row in rows {
        keys_by_handler
            .entry(&row.task_name)
            .or_default()
            .push(row.key_value.clone());
    }
    let mut groups = keys_by_handler
        .into_iter()
        .map(|(handler, keys)| {
            table
                .task_name
                .eq(db::val(handler.to_owned()))
                .and(table.key_value.in_values(keys))
        })
        .collect::<VecDeque<_>>();
    // Merge groups pairwise so many distinct handlers cannot recreate a deep OR chain.
    while let Some(left) = groups.pop_front() {
        let Some(right) = groups.pop_front() else {
            return Some(left);
        };
        groups.push_back(left.or(right));
    }
    None
}

/// Creates the initial schedule row without treating its first occurrence as complete.
fn schedule_row(
    name: &str,
    occurrence: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<TaskScheduleRow, TaskRuntimeError> {
    let before = occurrence
        .checked_sub_signed(chrono::Duration::nanoseconds(1))
        .ok_or_else(|| {
            TaskRuntimeError::TaskExecutionError("scheduled occurrence is outside range".into())
        })?;
    Ok(TaskScheduleRow {
        name: name.into(),
        last_submitted_at: before,
        updated_at: now,
    })
}

/// Creates a cursor row without overwriting a concurrent worker's position.
async fn insert_schedule_if_missing(
    transaction: &mut db::DbTransaction<'_>,
    row: &TaskScheduleRow,
) -> Result<(), TaskRuntimeError> {
    let table = DbTaskStore::schedule_table();
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    {
        use crate::db::backend::IgnoreConflictsExt as _;
        db::from(&table)
            .insert_many(std::slice::from_ref(row))
            .ignore_conflicts_on(&table.name)
            .exec(transaction)
            .await?;
    }
    #[cfg(all(feature = "mysql", not(any(feature = "postgres", feature = "sqlite"))))]
    {
        use crate::db::backend::IgnoreErrorsExt as _;
        db::from(&table)
            .insert_many(std::slice::from_ref(row))
            .ignore_errors()
            .exec(transaction)
            .await?;
    }
    Ok(())
}

/// Advances one locked cursor after its task submission has been resolved.
async fn update_schedule_cursor(
    transaction: &mut db::DbTransaction<'_>,
    name: &str,
    occurrence: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<(), TaskRuntimeError> {
    let table = DbTaskStore::schedule_table();
    let patch = TaskSchedulePatch {
        last_submitted_at: occurrence,
        updated_at: now,
    };
    db::from(&table)
        .filter(table.name.eq(db::val(name.to_owned())))
        .update(&patch)
        .exec(transaction)
        .await?;
    Ok(())
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// Locks one schedule cursor before deciding whether an occurrence was covered.
async fn load_schedule_for_update(
    transaction: &mut db::DbTransaction<'_>,
    name: &str,
) -> Result<Option<TaskScheduleRow>, TaskRuntimeError> {
    use crate::db::backend::RowLockExt as _;
    let table = DbTaskStore::schedule_table();
    db::from(&table)
        .filter(table.name.eq(db::val(name.to_owned())))
        .for_update()
        .first::<TaskScheduleRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}

#[cfg(feature = "sqlite")]
/// Reads one schedule cursor inside SQLite's serial write transaction.
async fn load_schedule_for_update(
    transaction: &mut db::DbTransaction<'_>,
    name: &str,
) -> Result<Option<TaskScheduleRow>, TaskRuntimeError> {
    let table = DbTaskStore::schedule_table();
    db::from(&table)
        .filter(table.name.eq(db::val(name.to_owned())))
        .first::<TaskScheduleRow>()
        .exec(transaction)
        .await
        .map_err(TaskRuntimeError::from)
}
