use super::super::{store::DbTaskStore, submit::tx_tests::fixture};
use crate::tasks::store::memory::tests::{claim, conf, flow_record, record, write};
use crate::tasks::{
    DEFAULT_TASK_LANE, TaskCommit, TaskId, TaskOutcome, TaskRecord, TaskStore as _, TaskWrite,
};
use std::time::Duration;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// A caller's older consistent snapshot must not hide a later select subscription.
/// An independent lock on the retained child forces a whole-attempt rollback before re-arm.
#[cfg(not(feature = "sqlite"))]
#[tokio::test]
#[ignore = "needs two live server connections"]
async fn snapshot_cancel_and_contended_rearm() -> Result<(), String> {
    use crate::db::{self, DbSession as _};
    let (db, site, _) = fixture().await?;
    let s = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        conf(),
    );
    let node = uuid::Uuid::now_v7();
    s.initialize().await.map_err(err)?;
    s.register_node(&node).await.map_err(err)?;
    let mut caller = s.pool.begin().await.map_err(err)?;
    let _: (i64,) = caller
        .fetch_one(db::Statement::raw("SELECT COUNT(*) FROM vyuh_tasks"))
        .await
        .map_err(err)?;
    let (_, ps) = s
        .store_admitted(vec![write(flow_record())], &node, 1)
        .await
        .map_err(err)?;
    let p = ps.first().ok_or("missing flow")?;
    let (a, b) = (child("late-a"), child("late-b"));
    let (aid, bid) = (a.record.id, b.record.id);
    s.commit_tasks(&[decision(
        p,
        TaskOutcome::Select {
            state: "0".into(),
            children: vec![a, b],
        },
    )?])
    .await
    .map_err(err)?;
    match s.cancel_tx(&mut caller, aid).await {
        Ok(()) => (),
        #[cfg(feature = "mysql")]
        Err(crate::tasks::TaskRuntimeError::StoreError(e)) if s.retryable_conflict(&e) => {
            // MariaDB can reject an old read view with ER_CHECKREAD. Never continue
            // the partially executed caller transaction or treat this as a missing child.
            caller.rollback().await.map_err(err)?;
            assert!(!snapshot(&s, aid).await?.cancelled);
            assert_eq!(
                snapshot(&s, p.id).await?.status,
                crate::tasks::TaskStatus::Suspended
            );
            caller = s.pool.begin().await.map_err(err)?;
            s.cancel_tx(&mut caller, aid).await.map_err(err)?;
        }
        Err(e) => return Err(format!("caller cancellation: {e}")),
    }
    assert_eq!(
        snapshot(&s, p.id).await?.status,
        crate::tasks::TaskStatus::Suspended
    );
    caller.commit().await.map_err(err)?;
    let poll = s.claim_tasks(&node, &[claim()]).await.map_err(err)?;
    let parent = poll
        .lanes
        .iter()
        .flat_map(|l| &l.tasks)
        .find(|r| r.id == p.id)
        .ok_or("no resumed parent")?;
    let recovered = s
        .recover_claims(&node, &[claim()], poll.clone())
        .await
        .map_err(err)?;
    let replay = recovered
        .lanes
        .iter()
        .flat_map(|l| &l.tasks)
        .find(|r| r.id == p.id)
        .ok_or("no replay")?;
    assert!(replay.from_select);
    assert_eq!(replay.resume_input, parent.resume_input);
    let (index, winner) = replay
        .resume_input::<(usize, Result<(), crate::tasks::TaskFailure>)>()
        .map_err(err)?
        .ok_or("missing result")?
        .map_err(err)?;
    assert_eq!(index, 0);
    assert!(winner.is_err_and(|e| e.task_id() == Some(&aid)));

    let mut peer = s.pool.begin().await.map_err(err)?;
    let slot = super::commit::parameter(1);
    let sql = format!("SELECT id FROM vyuh_tasks WHERE id={slot} FOR UPDATE");
    let _: (uuid::Uuid,) = peer
        .fetch_one(db::Statement::raw(&sql).bind(bid.into_uuid()))
        .await
        .map_err(err)?;
    let retained = child("late-b");
    let never = retained.record.id;
    let cmd = [decision(
        parent,
        TaskOutcome::Select {
            state: "1".into(),
            children: vec![retained],
        },
    )?];
    let fail = tokio::time::timeout(Duration::from_secs(3), s.commit_tasks(&cmd))
        .await
        .map_err(err)?;
    assert!(
        matches!(fail,Err(crate::tasks::store::StoreFailure::BeforeCommit(crate::tasks::TaskRuntimeError::StoreError(ref e))) if e.code()=="serialization_failure"),
        "unexpected lock result: {fail:?}"
    );
    assert_eq!(snapshot(&s, p.id).await?.resume_input, parent.resume_input);
    peer.rollback().await.map_err(err)?;
    s.commit_tasks(&cmd).await.map_err(err)?;
    assert!(s.get_task(never).await.map_err(err)?.is_none());
    assert_eq!(
        snapshot(&s, p.id).await?.status,
        crate::tasks::TaskStatus::Suspended
    );
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}

/// A losing sibling's key must be checked before it is released. A competing
/// child decision cannot create descendants once its parent has dropped it.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "needs a disposable dbharness admin URL"
)]
async fn exit_arbitration_precedes_nested_decisions() -> Result<(), String> {
    let (db, site, _) = fixture().await?;
    let mut config = conf();
    config
        .idempotency
        .push(crate::tasks::store::TaskIdempotencyConf {
            handler: "flow".into(),
            revision: "1".into(),
        });
    let s = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        config,
    );
    let node = uuid::Uuid::now_v7();
    s.initialize().await.map_err(err)?;
    s.register_node(&node).await.map_err(err)?;
    for scalar in [true, false] {
        let (p, b) = open_pair(&s, node, scalar).await?;
        let (b, surviving_grandchild) = nested_winner(&s, node, &b).await?;
        let next = keyed_flow();
        let proposed = next.record.id;
        let exit = if scalar {
            TaskOutcome::Spawn {
                state: "1".into(),
                child: next,
            }
        } else {
            TaskOutcome::All {
                state: "1".into(),
                children: vec![next],
            }
        };
        let fresh = child("must-not-exist");
        let unborn = fresh.record.id;
        let mut batch = [
            decision(
                &b,
                TaskOutcome::Select {
                    state: "2".into(),
                    children: vec![fresh],
                },
            )?,
            decision(&p, exit)?,
        ];
        if scalar {
            batch.reverse();
        }
        let reply = s.commit_tasks(&batch).await.map_err(err)?;
        assert_eq!(reply.rejected, [b.id]);
        let closed = snapshot(&s, p.id).await?;
        assert_eq!(closed.status, crate::tasks::TaskStatus::Failed);
        assert!(
            closed
                .last_result
                .as_deref()
                .is_some_and(|r| r.contains("conflict"))
        );
        assert!(snapshot(&s, b.id).await?.cancelled);
        let grandchild = snapshot(&s, surviving_grandchild).await?;
        assert_eq!(grandchild.status, crate::tasks::TaskStatus::Running);
        assert!(!grandchild.cancelled);
        for id in [proposed, unborn] {
            assert!(s.get_task(id).await.map_err(err)?.is_none());
        }
    }
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}

fn keyed_flow() -> TaskWrite {
    let mut flow = flow_record();
    flow.idempotency_key = Some("nested".into());
    flow.idempotency_fingerprint = Some("original".into());
    write(flow)
}

/// Creates grandchildren in an earlier committed transaction. Losing the later
/// parent/child race must not roll those descendants back or cancel them.
async fn nested_winner(
    s: &DbTaskStore,
    node: uuid::Uuid,
    nested: &TaskRecord,
) -> Result<(TaskRecord, TaskId), String> {
    let (c, d) = (write(record()), write(record()));
    let (cid, did) = (c.record.id, d.record.id);
    let arm = decision(
        nested,
        TaskOutcome::Select {
            state: "nested".into(),
            children: vec![c, d],
        },
    )?;
    s.commit_admitted(&[arm], &node, 2, &[])
        .await
        .map_err(err)?;
    s.commit_tasks(&[decision(&snapshot(s, did).await?, TaskOutcome::Complete)?])
        .await
        .map_err(err)?;
    let b = claim_one(s, node).await?;
    assert_eq!(b.id, nested.id);
    assert!(b.from_select);
    Ok((b, cid))
}

/// A failure while cancelling a dropped child rolls back the earlier parent
/// checkpoint and provisional keys, not merely the last failed statement.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "needs a disposable dbharness admin URL"
)]
async fn rollback_after_parent_reservation() -> Result<(), String> {
    use crate::db::DbSession as _;
    let (db, site, _) = fixture().await?;
    let mut config = conf();
    config
        .idempotency
        .push(crate::tasks::store::TaskIdempotencyConf {
            handler: "flow".into(),
            revision: "1".into(),
        });
    let s = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        config,
    );
    let node = uuid::Uuid::now_v7();
    s.initialize().await.map_err(err)?;
    s.register_node(&node).await.map_err(err)?;
    let (p, b) = open_pair(&s, node, false).await?;
    #[cfg(feature = "sqlite")]
    let sql = "CREATE TRIGGER block_select_drop BEFORE UPDATE OF cancelled ON vyuh_tasks WHEN NEW.cancelled BEGIN SELECT RAISE(ABORT, 'select test fault'); END";
    #[cfg(not(feature = "sqlite"))]
    let sql = "ALTER TABLE vyuh_tasks ADD CONSTRAINT block_select_drop CHECK (NOT cancelled)";
    s.pool
        .clone()
        .execute(crate::db::Statement::raw(sql))
        .await
        .map_err(err)?;
    let fresh = child("provisional");
    let proposed = fresh.record.id;
    let replacement = decision(
        &p,
        TaskOutcome::Select {
            state: "replacement".into(),
            children: vec![fresh],
        },
    )?;
    let failure = s
        .commit_tasks(&[replacement])
        .await
        .expect_err("injected drop must roll back");
    assert!(matches!(
        failure,
        crate::tasks::store::StoreFailure::BeforeCommit(_)
    ));
    let restored = snapshot(&s, p.id).await?;
    assert_eq!(
        (restored.status, restored.state, restored.resume_input),
        (p.status, p.state, p.resume_input)
    );
    assert!(!snapshot(&s, b.id).await?.cancelled);
    assert!(s.get_task(proposed).await.map_err(err)?.is_none());
    assert!(
        s.store_tasks(vec![child("provisional")])
            .await
            .map_err(err)?[0]
            .id()
            .is_some()
    );
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}

/// A re-armed select retains its child identity; a later tree sweep closes both the
/// original child and the new branch without creating the proposed replacement.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "requires an isolated dbharness admin URL"
)]
async fn cancel_tree_retained_select() -> Result<(), String> {
    let (db, site, _) = fixture().await?;
    let mut config = conf();
    config
        .idempotency
        .push(crate::tasks::store::TaskIdempotencyConf {
            handler: "flow".into(),
            revision: "1".into(),
        });
    let store = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        config,
    );
    let node = uuid::Uuid::now_v7();
    store.initialize().await.map_err(err)?;
    store.register_node(&node).await.map_err(err)?;
    let (parent, retained) = open_pair(&store, node, false).await?;
    let (again, new) = (keyed_flow(), child("new-branch"));
    let (unused, added) = (again.record.id, new.record.id);
    let outcome = TaskOutcome::Select {
        state: "1".into(),
        children: vec![again, new],
    };
    store
        .commit_tasks(&[decision(&parent, outcome)?])
        .await
        .map_err(err)?;
    assert!(store.get_task(unused).await.map_err(err)?.is_none());
    assert!(store.get_task(added).await.map_err(err)?.is_some());
    super::super::submit::tx_tests::workflow_tasks(&store)?
        .cancel_tree(parent.id)
        .await
        .map_err(err)?;
    for id in [parent.id, retained.id, added] {
        assert!(store.cancellation(id).await.map_err(err)?);
    }
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}

/// Leaves an active Flow parent with one offered child and an unfinished keyed Flow sibling.
async fn open_pair(
    s: &DbTaskStore,
    node: uuid::Uuid,
    rollback: bool,
) -> Result<(TaskRecord, TaskRecord), String> {
    let (_, ps) = s
        .store_admitted(vec![write(flow_record())], &node, 1)
        .await
        .map_err(err)?;
    let p = ps.first().ok_or("missing parent")?;
    let a = write(record());
    let b = keyed_flow();
    let (aid, bid) = (a.record.id, b.record.id);
    let select = decision(
        p,
        TaskOutcome::Select {
            state: "0".into(),
            children: vec![a, b],
        },
    )?;
    s.commit_admitted(&[select], &node, 2, &[])
        .await
        .map_err(err)?;
    if rollback {
        let mut tx = s.pool.begin().await.map_err(err)?;
        s.cancel_tx(&mut tx, aid).await.map_err(err)?;
        tx.rollback().await.map_err(err)?;
        assert_eq!(
            snapshot(s, p.id).await?.status,
            crate::tasks::TaskStatus::Suspended
        );
        assert!(!snapshot(s, aid).await?.cancelled);
    }
    s.commit_tasks(&[decision(&snapshot(s, aid).await?, TaskOutcome::Complete)?])
        .await
        .map_err(err)?;
    let parent = claim_one(s, node).await?;
    assert!(parent.from_select);
    Ok((parent, snapshot(s, bid).await?))
}

fn child(key: &str) -> TaskWrite {
    let mut record = record();
    record.idempotency_key = Some(key.into());
    record.idempotency_fingerprint = Some(key.into());
    write(record)
}

fn decision(r: &TaskRecord, outcome: TaskOutcome) -> Result<TaskCommit, String> {
    Ok(TaskCommit::Outcome {
        node_id: r.node_id.ok_or("missing node")?,
        lane: DEFAULT_TASK_LANE,
        owner_token: None,
        task_id: r.id,
        attempts: r.attempts,
        from_select: r.from_select,
        fanout_bytes: None,
        outcome,
    })
}

async fn snapshot(s: &DbTaskStore, id: TaskId) -> Result<TaskRecord, String> {
    s.get_task(id)
        .await
        .map_err(err)?
        .ok_or_else(|| format!("missing task {id}"))
}

async fn claim_one(s: &DbTaskStore, node: uuid::Uuid) -> Result<TaskRecord, String> {
    s.claim_tasks(&node, &[claim()])
        .await
        .map_err(err)?
        .lanes
        .into_iter()
        .flat_map(|l| l.tasks)
        .next()
        .ok_or_else(|| "no work claimed".into())
}

/// Two independent completions race to wake one ownerless parent. Re-arm must offer the
/// other terminal branch exactly once without inserting fresh work or charging another attempt.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "needs a disposable dbharness admin URL"
)]
async fn simultaneous_terminals_and_rearm() -> Result<(), String> {
    let (db, site, _) = fixture().await?;
    let s = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        conf(),
    );
    let node = uuid::Uuid::now_v7();
    s.initialize().await.map_err(err)?;
    s.register_node(&node).await.map_err(err)?;
    let (_, p) = s
        .store_admitted(vec![write(flow_record())], &node, 1)
        .await
        .map_err(err)?;
    let p = p.first().ok_or("missing flow")?;
    let branches = [child("a"), child("b")];
    let [a, b] = branches.each_ref().map(|w| w.record.id);
    let open = decision(
        p,
        TaskOutcome::Select {
            state: "0".into(),
            children: branches.to_vec(),
        },
    )?;
    let receipt = s
        .commit_admitted(&[open], &node, 2, &[])
        .await
        .map_err(err)?;
    assert!(!receipt.tasks.iter().any(|r| r.id == p.id));
    let ac = [decision(
        &snapshot(&s, a).await?,
        TaskOutcome::CompleteWith {
            output: "11".into(),
        },
    )?];
    let bc = [decision(
        &snapshot(&s, b).await?,
        TaskOutcome::CompleteWith {
            output: "22".into(),
        },
    )?];
    let (left, right) = tokio::join!(s.commit_tasks(&ac), s.commit_tasks(&bc));
    for (attempt, cmd) in [(left, &ac), (right, &bc)] {
        match attempt {
            Ok(r) => assert!(r.rejected.is_empty()),
            Err(crate::tasks::store::StoreFailure::BeforeCommit(
                crate::tasks::TaskRuntimeError::StoreError(e),
            )) if matches!(
                e.code(),
                "database_busy" | "database_locked" | "serialization_failure" | "deadlock"
            ) || {
                #[cfg(any(feature = "mysql", feature = "sqlite"))]
                {
                    s.retryable_conflict(&e)
                }
                #[cfg(feature = "postgres")]
                {
                    false
                }
            } =>
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert!(s.commit_tasks(cmd).await.map_err(err)?.rejected.is_empty());
            }
            Err(e) => return Err(err(e)),
        }
    }
    let parent = claim_one(&s, node).await?;
    assert!(parent.from_select);
    let first = parent
        .resume_input::<(usize, Result<i32, crate::tasks::TaskFailure>)>()
        .map_err(err)?
        .ok_or("missing first")?
        .map_err(err)?;
    assert_eq!(first.1.map_err(err)?, [11, 22][first.0]);
    // Global key ownership is free to move; only the previous membership may be reused.
    let mut other = child("a");
    other.initial_delay = Some(Duration::from_secs(3600));
    let unrelated = other.record.id;
    assert_eq!(
        s.store_tasks(vec![other]).await.map_err(err)?[0].id(),
        Some(unrelated)
    );
    let next = vec![child("a"), child("b")];
    let proposed: Vec<_> = next.iter().map(|w| w.record.id).collect();
    let rearm = decision(
        &parent,
        TaskOutcome::Select {
            state: "1".into(),
            children: next,
        },
    )?;
    s.commit_tasks(std::slice::from_ref(&rearm))
        .await
        .map_err(err)?;
    let recovered = s.commit_tasks(&[rearm]).await.map_err(err)?;
    assert_eq!(recovered.rejected, [parent.id]);
    let second = claim_one(&s, node).await?;
    assert!(second.from_select);
    let result = second
        .resume_input::<(usize, Result<i32, crate::tasks::TaskFailure>)>()
        .map_err(err)?
        .ok_or("missing second")?
        .map_err(err)?;
    assert_eq!(result.0, 1 - first.0);
    assert_eq!(result.1.map_err(err)?, [11, 22][result.0]);
    for id in proposed {
        assert!(s.get_task(id).await.map_err(err)?.is_none());
    }
    assert!(!snapshot(&s, unrelated).await?.cancelled);
    s.commit_tasks(&[decision(&second, TaskOutcome::Complete)?])
        .await
        .map_err(err)?;
    assert_eq!(
        snapshot(&s, p.id).await?.status,
        crate::tasks::TaskStatus::Succeeded
    );
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}

/// Retires only the old test owner through the regular heartbeat path.
async fn retire_owner(store: &DbTaskStore, old: uuid::Uuid, new: uuid::Uuid) -> Result<(), String> {
    use crate::db::DbSession as _;
    #[cfg(feature = "postgres")]
    let sql = "UPDATE vyuh_task_nodes SET heartbeat_at = '2000-01-01 00:00:00' WHERE id = $1";
    #[cfg(not(feature = "postgres"))]
    let sql = "UPDATE vyuh_task_nodes SET heartbeat_at = '2000-01-01 00:00:00' WHERE id = ?";
    store
        .pool
        .clone()
        .execute(crate::db::Statement::raw(sql).bind(old))
        .await
        .map_err(err)?;
    store.register_node(&new).await.map_err(err)?;
    assert!(
        store
            .heartbeat(&new, Duration::from_secs(72))
            .await
            .map_err(err)?
    );
    assert!(
        !store
            .heartbeat(&old, Duration::from_secs(72))
            .await
            .map_err(err)?
    );
    Ok(())
}

/// Reclaims the durable parent snapshot by ID; the sibling may be claimed in the same batch.
async fn reclaim_parent(
    store: &DbTaskStore,
    new: uuid::Uuid,
    id: TaskId,
) -> Result<TaskRecord, String> {
    store
        .claim_tasks(&new, &[claim()])
        .await
        .map_err(err)?
        .lanes
        .into_iter()
        .flat_map(|lane| lane.tasks)
        .find(|r| r.id == id)
        .ok_or_else(|| "orphaned select parent".into())
}

/// Node retirement preserves the exact offer; a late commit cannot close the new owner's group.
#[tokio::test]
#[cfg_attr(not(feature = "sqlite"), ignore = "requires a disposable database")]
async fn retired_owner_replay() -> Result<(), String> {
    use crate::tasks::TaskStatus;
    let (db, site, _) = fixture().await?;
    let mut config = conf();
    config
        .idempotency
        .push(crate::tasks::store::TaskIdempotencyConf {
            handler: "flow".into(),
            revision: "1".into(),
        });
    let store = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        config,
    );
    let old = uuid::Uuid::now_v7();
    let new = uuid::Uuid::now_v7();
    store.initialize().await.map_err(err)?;
    store.register_node(&old).await.map_err(err)?;
    let (parent, sibling) = open_pair(&store, old, false).await?;
    let stale = decision(&parent, TaskOutcome::Complete)?;
    let offer = parent
        .resume_input
        .as_deref()
        .ok_or("missing offered result")?;
    retire_owner(&store, old, new).await?;
    let recovered = reclaim_parent(&store, new, parent.id).await?;
    assert!(recovered.from_select);
    assert_eq!(recovered.node_id, Some(new));
    assert_eq!(recovered.attempts, parent.attempts + 1);
    assert_eq!(recovered.resume_input.as_deref(), Some(offer));
    assert_eq!(
        store.commit_tasks(&[stale]).await.map_err(err)?.rejected,
        [parent.id]
    );
    assert!(!snapshot(&store, sibling.id).await?.cancelled);
    let close = decision(&recovered, TaskOutcome::Complete)?;
    assert!(
        store
            .commit_tasks(&[close])
            .await
            .map_err(err)?
            .rejected
            .is_empty()
    );
    assert_eq!(
        snapshot(&store, parent.id).await?.status,
        TaskStatus::Succeeded
    );
    let sibling = snapshot(&store, sibling.id).await?;
    assert!(sibling.cancelled);
    assert_eq!(sibling.status, TaskStatus::Failed);
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(err)
}
