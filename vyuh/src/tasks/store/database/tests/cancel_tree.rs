use super::super::submit::tx_tests::workflow_tasks;
use super::*;
use crate::tasks::{
    DEFAULT_TASK_LANE, TaskStore, Tasks,
    store::{
        TestError,
        memory::tests::{conf, flow_record, record, write},
    },
};

/// Measures caller-only discovery and cancellation against growing retained history.
/// The timed region excludes fixture creation. Run in isolation on a disposable database.
#[tokio::test]
#[ignore = "retained-history measurement"]
async fn tree_history_cost() -> Result<(), String> {
    let (database, site, _) = super::super::submit::tx_tests::fixture().await?;
    let store = site.site().task_store();
    for history in [0, 10_000] {
        for _ in 0..history / 250 {
            let rows: Vec<_> = (0..250)
                .map(|_| {
                    TaskRow::from(TaskRecord {
                        status: TaskStatus::Succeeded,
                        ..record()
                    })
                })
                .collect();
            db::from(&DbTaskStore::table())
                .insert_many(&rows)
                .exec(&mut store.pool.clone())
                .await
                .map_err(|e| e.to_string())?;
        }
        for _ in 0..5 {
            let root = flow_record();
            let rows: Vec<_> = std::iter::once(TaskRow::from(root.clone()))
                .chain((0..32).map(|_| {
                    TaskRow::from(TaskRecord {
                        parent_id: Some(root.id),
                        root_id: Some(root.id),
                        ..record()
                    })
                }))
                .collect();
            db::from(&DbTaskStore::table())
                .insert_many(&rows)
                .exec(&mut store.pool.clone())
                .await
                .map_err(|e| e.to_string())?;
            let clock = std::time::Instant::now();
            assert_eq!(
                store
                    .active_descendants(root.id, 1024)
                    .await
                    .map_err(|e| e.to_string())?
                    .len(),
                32
            );
            let scan = clock.elapsed();
            let clock = std::time::Instant::now();
            site.site()
                .tasks()
                .cancel_tree(root.id)
                .await
                .map_err(|e| e.to_string())?;
            eprintln!(
                "TREE history={history} scan_us={} sweep_us={}",
                scan.as_micros(),
                clock.elapsed().as_micros()
            );
        }
    }
    site.shutdown_and_wait().await;
    database.teardown().await.map_err(|e| e.to_string())
}

/// Seed a root with a claimed nested Flow, as if its scalar spawn had committed.
async fn seed_pair(
    store: &DbTaskStore,
    node: uuid::Uuid,
) -> Result<(TaskId, TaskRecord), TestError> {
    let root = TaskRecord {
        status: TaskStatus::Suspended,
        ..flow_record()
    };
    let nested = TaskRecord {
        parent_id: Some(root.id),
        root_id: Some(root.id),
        node_id: Some(node),
        attempts: 1,
        step_attempts: 1,
        status: TaskStatus::Running,
        ..flow_record()
    };
    db::from(&DbTaskStore::table())
        .insert_many(&[TaskRow::from(root.clone()), TaskRow::from(nested.clone())])
        .exec(&mut store.pool.clone())
        .await
        .map_err(TaskRuntimeError::from)?;
    Ok((root.id, nested))
}

/// Build a new child sorting before its creator, to catch ID-cursor implementations.
fn decision(parent: &TaskRecord, mode: &str, node: uuid::Uuid) -> (TaskId, TaskCommit) {
    let mut child = record();
    let mut bytes = *child.id.into_uuid().as_bytes();
    bytes[0] = 0;
    let id = TaskId::new(uuid::Uuid::from_bytes(bytes));
    child.id = id;
    let child = write(child);
    let state = "0".into();
    let outcome = match mode {
        "spawn" => TaskOutcome::Spawn { state, child },
        "all" => TaskOutcome::All {
            state,
            children: vec![child],
        },
        _ => TaskOutcome::Select {
            state,
            children: vec![child],
        },
    };
    (
        id,
        TaskCommit::Outcome {
            from_select: false,
            fanout_bytes: None,
            node_id: node,
            attempts: 1,
            owner_token: None,
            lane: DEFAULT_TASK_LANE,
            task_id: parent.id,
            outcome,
        },
    )
}

/// Exercise independent connections and both sides of the workflow/cancellation commit boundary.
/// Discovery while the workflow transaction is open sees F, never its uncommitted child.
async fn race(
    store: &DbTaskStore,
    tasks: &Tasks,
    node: uuid::Uuid,
    mode: &str,
    child_first: bool,
) -> Result<(), TestError> {
    let (root, nested) = seed_pair(store, node).await?;
    assert!(tasks.cancel_tree(nested.id).await.is_err());
    tasks.cancel(root).await?;
    let (child, cmd) = decision(&nested, mode, node);
    let cmds = [cmd];
    let mut peer = store.pool.begin().await.map_err(TaskRuntimeError::from)?;
    if child_first {
        let commands = prepare_commits(
            &cmds,
            store.commit_batch_size,
            store.runtime_conf.max_all_children,
        )?;
        let prepared = store
            .stage_commits(&mut peer, &cmds, commands, None, &[])
            .await?;
        assert!(prepared.rejected.is_empty());
        let old_page = store.active_descendants(root, 1).await?;
        assert_eq!(old_page, [nested.id]);
        peer.commit().await.map_err(TaskRuntimeError::from)?;
        // Commit exactly the page seen during the concurrent spawn. Cancellation
        // of the nested Flow alone must not make us overlook its earlier-sorting child.
        tasks.cancel(nested.id).await?;
        assert!(store.get_task(child).await?.is_some());
    } else {
        store.cancel_tx(&mut peer, nested.id).await?;
        assert!(!store.cancellation(nested.id).await?);
        peer.commit().await.map_err(TaskRuntimeError::from)?;
        assert_eq!(store.commit_tasks(&cmds).await?.rejected, [nested.id]);
        assert!(store.get_task(child).await?.is_none());
    }
    tasks.cancel_tree(root).await?;
    tasks.cancel_tree(root).await?;
    assert!(store.active_descendants(root, 2).await?.is_empty());
    assert!(store.cancellation(nested.id).await?);
    if child_first {
        assert!(store.cancellation(child).await?);
    }
    Ok(())
}

/// Runs the six commit-order cases against the same implementation used on each database.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "requires an isolated dbharness admin URL"
)]
async fn cancel_tree_races() -> Result<(), String> {
    let (database, site, _) = super::super::submit::tx_tests::fixture().await?;
    let store = DbTaskStore::new(
        database.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        conf(),
    );
    let node = uuid::Uuid::now_v7();
    store.initialize().await.map_err(|e| e.to_string())?;
    store
        .register_node(&node)
        .await
        .map_err(|e| e.to_string())?;
    let tasks = workflow_tasks(&store)?;
    for mode in ["spawn", "all", "select"] {
        for child_first in [true, false] {
            race(&store, &tasks, node, mode, child_first)
                .await
                .map_err(|e| format!("{mode}, child first={child_first}: {e}"))?;
        }
    }
    site.shutdown_and_wait().await;
    database.teardown().await.map_err(|e| e.to_string())
}

/// Two independent callers cancel while a real select commit holds the nested Flow row.
/// Release the writer only after each sweep has been polled. A native transaction conflict
/// is allowed, but the caller must then be able to finish with the original root ID.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "requires an isolated dbharness admin URL"
)]
async fn competing_tree_sweeps() -> Result<(), String> {
    let (database, site, _) = super::super::submit::tx_tests::fixture().await?;
    let err = |e: TestError| e.to_string();
    let store = DbTaskStore::new(
        database.pool().as_sqlx().clone(),
        256,
        Duration::from_secs(300),
        conf(),
    );
    let node = uuid::Uuid::now_v7();
    store
        .register_node(&node)
        .await
        .map_err(|e| e.to_string())?;
    let (root, nested) = seed_pair(&store, node).await.map_err(err)?;
    let tasks = workflow_tasks(&store)?;
    let (child, cmd) = decision(&nested, "select", node);
    let cmds = [cmd];
    let mut writer = store.pool.begin().await.map_err(|e| e.to_string())?;
    let map = prepare_commits(&cmds, 256, 256).map_err(|e| e.to_string())?;
    store
        .stage_commits(&mut writer, &cmds, map, None, &[])
        .await
        .map_err(|e| e.to_string())?;
    let mut a = std::pin::pin!(tasks.cancel_tree(root));
    let mut b = std::pin::pin!(tasks.cancel_tree(root));
    assert!(futures::poll!(&mut a).is_pending());
    assert!(futures::poll!(&mut b).is_pending());
    let (a, b, committed) = tokio::join!(a, b, async {
        tokio::task::yield_now().await;
        writer.commit().await
    });
    committed.map_err(|e| e.to_string())?;
    for result in [a, b] {
        if let Err(error) = result {
            match &error {
                TaskRuntimeError::StoreError(e)
                    if matches!(
                        e.code(),
                        "serialization_failure" | "deadlock" | "database_busy" | "database_locked"
                    ) =>
                {
                    ()
                }
                #[cfg(any(feature = "sqlite", feature = "mysql"))]
                TaskRuntimeError::StoreError(e) if store.retryable_conflict(e) => (),
                _ => return Err(error.to_string()),
            }
            tasks.cancel_tree(root).await.map_err(|e| e.to_string())?;
        }
    }
    for id in [root, nested.id, child] {
        assert!(store.cancellation(id).await.map_err(|e| e.to_string())?);
    }
    site.shutdown_and_wait().await;
    database.teardown().await.map_err(|e| e.to_string())
}

/// Publisher-heavy descendant pages must fit the normal fan-out budget without touching
/// independent tasks, reviving a terminal child, or requiring the root to remain active.
#[tokio::test]
#[cfg_attr(
    not(feature = "sqlite"),
    ignore = "requires an isolated dbharness admin URL"
)]
async fn cancel_tree_publisher_pages() -> Result<(), String> {
    use crate::tasks::{TaskConf, models::ShareRole};
    let config = TaskConf::default()
        .commit_batch_size(4)
        .max_all_children(16);
    let (database, site, _) = super::super::submit::tx_tests::fixture().await?;
    let mut policy = conf();
    policy.max_all_children = config.all_limit();
    let store = DbTaskStore::new(
        database.pool().as_sqlx().clone(),
        config.commit_batch_size_value(),
        Duration::from_secs(300),
        policy,
    );
    let node = uuid::Uuid::now_v7();
    store
        .register_node(&node)
        .await
        .map_err(|e| e.to_string())?;
    let (root, nested) = seed_pair(&store, node).await.map_err(|e| e.to_string())?;
    let children: Vec<_> = (0..10)
        .map(|i| {
            write(TaskRecord {
                share_role: ShareRole::Publisher,
                idempotency_key: Some(i.to_string()),
                idempotency_fingerprint: Some("prepared".into()),
                ..record()
            })
        })
        .collect();
    let ids: Vec<_> = children.iter().map(|c| c.record.id).collect();
    let (_, mut command) = decision(&nested, "all", node);
    if let TaskCommit::Outcome { outcome, .. } = &mut command {
        *outcome = TaskOutcome::All {
            state: "null".into(),
            children,
        };
    }
    store
        .commit_tasks(&[command])
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(
        store
            .active_descendants(root, 32)
            .await
            .map_err(|e| e.to_string())?
            .len(),
        ids.len() + 1
    );
    let unrelated = record();
    let terminal = TaskRecord {
        parent_id: Some(root),
        root_id: Some(root),
        status: TaskStatus::Succeeded,
        ..record()
    };
    db::from(&DbTaskStore::table())
        .insert_many(&[
            TaskRow::from(unrelated.clone()),
            TaskRow::from(terminal.clone()),
        ])
        .exec(&mut store.pool.clone())
        .await
        .map_err(|e| e.to_string())?;
    let tasks = workflow_tasks(&store)?;
    tasks
        .cancel_tree(TaskId::new(uuid::Uuid::now_v7()))
        .await
        .map_err(|e| e.to_string())?;
    assert!(tasks.cancel_tree(unrelated.id).await.is_err());
    tasks.cancel(root).await.map_err(|e| e.to_string())?;
    tasks.cancel_tree(root).await.map_err(|e| e.to_string())?;
    for id in ids {
        assert!(store.cancellation(id).await.map_err(|e| e.to_string())?);
    }
    for id in [unrelated.id, terminal.id] {
        assert!(!store.cancellation(id).await.map_err(|e| e.to_string())?);
    }
    site.shutdown_and_wait().await;
    database.teardown().await.map_err(|e| e.to_string())
}
