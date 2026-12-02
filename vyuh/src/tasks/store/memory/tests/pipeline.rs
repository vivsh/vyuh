use super::*;
use crate::tasks::store::TestError;

fn missing() -> TaskRuntimeError {
    TaskRuntimeError::TaskExecutionError("missing pipeline fixture".into())
}

/// Stable keyed branch identity is independent of per-declaration task UUID.
fn keyed(name: &str, key: &str) -> TaskWrite {
    let mut row = if name == "flow" {
        flow_record()
    } else {
        record()
    };
    row.idempotency_key = Some(key.into());
    row.idempotency_fingerprint = Some("test".into());
    write(row)
}

/// Runs a real store selection through two claims, and leaves P and the loser running.
async fn after_winner(
    nested: bool,
) -> Result<(MemoryTaskStore, uuid::Uuid, TaskRecord, TaskRecord), TestError> {
    let (store, node, parent) = fixture().await?;
    let a = keyed("workflow", "a");
    let b = if nested {
        write(flow_record())
    } else {
        keyed("workflow", "b")
    };
    let (aid, bid) = (a.record.id, b.record.id);
    store
        .commit_tasks(&[output(
            &parent,
            TaskOutcome::Select {
                state: "0".into(),
                children: vec![a, b],
            },
        )?])
        .await?;
    let _ = next(&store, node).await?;
    let a = store.get_task(aid).await?.ok_or_else(missing)?;
    let b = store.get_task(bid).await?.ok_or_else(missing)?;
    store
        .commit_tasks(&[output(&a, TaskOutcome::Complete)?])
        .await?;
    let resumed = next(&store, node).await?;
    assert_eq!(resumed.id, parent.id);
    assert_eq!(
        resumed.resume_input.as_deref(),
        Some(r#"{"Ok":[0,{"Ok":null}]}"#)
    );
    Ok((store, node, resumed, b))
}

/// A retained child finishing in the same flush as re-arm is offered exactly once in either order.
#[tokio::test]
async fn select_rearm_and_completion() -> Result<(), TestError> {
    for reverse in [false, true] {
        let (store, node, p, b) = after_winner(false).await?;
        let proposal = keyed("workflow", "b");
        let discarded = proposal.record.id;
        let mut batch = vec![
            output(
                &p,
                TaskOutcome::Select {
                    state: "1".into(),
                    children: vec![proposal],
                },
            )?,
            output(
                &b,
                TaskOutcome::CompleteWith {
                    output: "42".into(),
                },
            )?,
        ];
        if reverse {
            batch.reverse();
        }
        store.commit_tasks(&batch).await?;
        assert!(store.get_task(discarded).await?.is_none());
        let p = next(&store, node).await?;
        assert_eq!(p.resume_input.as_deref(), Some(r#"{"Ok":[0,{"Ok":42}]}"#));
        assert_eq!(store.commit_tasks(&batch).await?.rejected.len(), 2);
    }
    Ok(())
}

/// Spawn and all arbitrate against the old branch's key before that branch is cancelled.
#[tokio::test]
async fn select_exit_checks_existing_hold() -> Result<(), TestError> {
    for scalar in [true, false] {
        let (store, _, p, b) = after_winner(false).await?;
        let replacement = keyed("workflow", "b");
        let proposed_id = replacement.record.id;
        let outcome = if scalar {
            TaskOutcome::Spawn {
                state: "1".into(),
                child: replacement,
            }
        } else {
            TaskOutcome::All {
                state: "1".into(),
                children: vec![replacement],
            }
        };
        store.commit_tasks(&[output(&p, outcome)?]).await?;
        assert_eq!(
            store.get_task(p.id).await?.ok_or_else(missing)?.status,
            TaskStatus::Failed
        );
        assert!(store.get_task(b.id).await?.ok_or_else(missing)?.cancelled);
        assert!(store.get_task(proposed_id).await?.is_none());
    }
    Ok(())
}

/// An accepted replacement cancels a dropped inner Flow before its output can cancel a grandchild.
#[tokio::test]
async fn select_nested_drop() -> Result<(), TestError> {
    for reverse in [false, true] {
        let (store, node, p, b) = after_winner(true).await?;
        let c = keyed("workflow", "c");
        let d = keyed("workflow", "d");
        let (cid, did) = (c.record.id, d.record.id);
        store
            .commit_tasks(&[output(
                &b,
                TaskOutcome::Select {
                    state: "0".into(),
                    children: vec![c, d],
                },
            )?])
            .await?;
        let _ = next(&store, node).await?;
        let d = store.get_task(did).await?.ok_or_else(missing)?;
        store
            .commit_tasks(&[output(&d, TaskOutcome::Complete)?])
            .await?;
        let b = next(&store, node).await?;
        let fresh = keyed("workflow", "unused");
        let fresh_id = fresh.record.id;
        let mut batch = vec![
            output(
                &p,
                TaskOutcome::All {
                    state: "1".into(),
                    children: vec![write(record())],
                },
            )?,
            output(
                &b,
                TaskOutcome::Select {
                    state: "1".into(),
                    children: vec![fresh],
                },
            )?,
        ];
        if reverse {
            batch.reverse();
        }
        store.commit_tasks(&batch).await?;
        assert_eq!(
            store.get_task(p.id).await?.ok_or_else(missing)?.status,
            TaskStatus::Suspended
        );
        assert!(store.get_task(b.id).await?.ok_or_else(missing)?.cancelled);
        assert_eq!(
            store.get_task(cid).await?.ok_or_else(missing)?.status,
            TaskStatus::Running
        );
        assert!(store.get_task(fresh_id).await?.is_none());
    }
    Ok(())
}

/// Creates a registered node and a pending Flow using the independent store API.
async fn fixture() -> Result<(MemoryTaskStore, uuid::Uuid, TaskRecord), TestError> {
    let store = MemoryTaskStore::new(32, conf());
    store.initialize().await?;
    let node = uuid::Uuid::now_v7();
    store.register_node(&node).await?;
    store.store_tasks(vec![write(flow_record())]).await?;
    let parent = next(&store, node).await?;
    Ok((store, node, parent))
}

/// Claims the next immutable fixture through the ordinary independent operation.
async fn next(store: &MemoryTaskStore, node: uuid::Uuid) -> Result<TaskRecord, TestError> {
    store
        .claim_tasks(&node, &[claim()])
        .await?
        .lanes
        .into_iter()
        .flat_map(|lane| lane.tasks)
        .next()
        .ok_or_else(|| missing().into())
}

fn output(task: &TaskRecord, outcome: TaskOutcome) -> Result<TaskCommit, TaskRuntimeError> {
    Ok(TaskCommit::Outcome {
        from_select: task.from_select,
        fanout_bytes: None,
        node_id: task.node_id.ok_or_else(missing)?,
        attempts: task.attempts,
        task_id: task.id,
        lane: DEFAULT_TASK_LANE,
        outcome,
        owner_token: None,
    })
}

/// Scalar children remain atomic, fenced, independently claimed and continuation-preserving.
#[tokio::test]
async fn sequential_children() -> Result<(), TestError> {
    let (store, node, mut parent) = fixture().await?;
    for value in 0..8 {
        let spawn = output(
            &parent,
            TaskOutcome::Spawn {
                state: value.to_string(),
                child: write(record()),
            },
        )?;
        let result = store.commit_tasks(std::slice::from_ref(&spawn)).await?;
        assert_eq!(result.wake_lanes, vec![DEFAULT_TASK_LANE]);
        assert_eq!(
            store.commit_tasks(&[spawn]).await?.rejected,
            vec![parent.id]
        );
        let child = next(&store, node).await?;
        assert_eq!(child.parent_id, Some(parent.id));
        assert_eq!(child.root_id, Some(parent.id));
        store
            .commit_tasks(&[output(
                &child,
                TaskOutcome::CompleteWith {
                    output: value.to_string(),
                },
            )?])
            .await?;
        parent = next(&store, node).await?;
        assert_eq!(parent.state.as_deref(), Some(value.to_string().as_str()));
        assert_eq!(parent.resume_input::<i32>()?, Some(Ok(value)));
        assert_eq!(parent.step_attempts, 1);
        assert_eq!(parent.attempts, value + 2);
    }
    store
        .commit_tasks(&[output(&parent, TaskOutcome::Complete)?])
        .await?;
    Ok(())
}

/// Out-of-order completion and cancellation count once; claim materializes submission order.
#[tokio::test]
async fn ordered_all_and_reclaim() -> Result<(), TestError> {
    let (store, node, parent) = fixture().await?;
    let children = [record(), record(), record()];
    let ids = children.each_ref().map(|child| child.id);
    store
        .commit_tasks(&[output(
            &parent,
            TaskOutcome::All {
                state: "42".into(),
                children: children.into_iter().map(write).collect(),
            },
        )?])
        .await?;
    let poll = store.claim_tasks(&node, &[claim()]).await?;
    let rows: Vec<_> = poll.lanes.into_iter().flat_map(|lane| lane.tasks).collect();
    for position in [2, 0] {
        let id = ids.get(position).ok_or_else(missing)?;
        let child = rows.iter().find(|row| row.id == *id).ok_or_else(missing)?;
        let result = output(
            child,
            TaskOutcome::CompleteWith {
                output: position.to_string(),
            },
        )?;
        store.commit_tasks(std::slice::from_ref(&result)).await?;
        assert_eq!(store.commit_tasks(&[result]).await?.rejected, vec![*id]);
    }
    assert_eq!(
        store.get_task(parent.id).await?.ok_or_else(missing)?.status,
        TaskStatus::Suspended
    );
    store
        .commit_tasks(&[TaskCommit::Cancel {
            task_id: *ids.get(1).ok_or_else(missing)?,
        }])
        .await?;
    let ready = store.get_task(parent.id).await?.ok_or_else(missing)?;
    assert_eq!(ready.status, TaskStatus::Pending);
    assert!(ready.resume_input.is_none());
    let resumed = next(&store, node).await?;
    verify_ordered_resume_and_reclaim(&store, node, resumed).await
}

/// Reclamation reuses the materialized envelope rather than collecting child results again.
async fn verify_ordered_resume_and_reclaim(
    store: &MemoryTaskStore,
    node: uuid::Uuid,
    resumed: TaskRecord,
) -> Result<(), TestError> {
    let values = resumed
        .resume_input::<Vec<Result<u32, crate::tasks::TaskFailure>>>()?
        .ok_or_else(missing)?
        .map_err(|e| TaskRuntimeError::TaskExecutionError(e.message().into()))?;
    assert_eq!(values.first(), Some(&Ok(0)));
    assert!(values.get(1).is_some_and(Result::is_err));
    assert_eq!(values.get(2), Some(&Ok(2)));
    store.return_claims(Some(node)).await?;
    let reclaimed = next(store, node).await?;
    assert_eq!(reclaimed.resume_input, resumed.resume_input);
    assert_eq!(reclaimed.attempts, resumed.attempts + 1);
    Ok(())
}

/// A cancelled parent cannot create children from an already-buffered stale spawn.
#[tokio::test]
async fn cancellation_fences_spawn() -> Result<(), TestError> {
    let (store, _, parent) = fixture().await?;
    let child = record();
    let child_id = child.id;
    store
        .commit_tasks(&[TaskCommit::Cancel { task_id: parent.id }])
        .await?;
    let result = store
        .commit_tasks(&[output(
            &parent,
            TaskOutcome::Spawn {
                state: "null".into(),
                child: write(child),
            },
        )?])
        .await?;
    assert_eq!(result.rejected, vec![parent.id]);
    assert!(store.get_task(child_id).await?.is_none());
    assert_eq!(
        store.get_task(parent.id).await?.ok_or_else(missing)?.status,
        TaskStatus::Failed
    );
    Ok(())
}
