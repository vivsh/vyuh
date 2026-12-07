use super::*;

/// A fresh caller can finish a partially cancelled tree, even when the root previously
/// succeeded. No ordinary Work outside its lineage is included.
#[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlite")))]
#[tokio::test]
async fn cancel_tree_resumes() -> Result<(), String> {
    let site = crate::Site::build(
        crate::SiteConf::default()
            .log_init(false)
            .tasks(crate::tasks::TaskConf::default().commit_batch_size(2)),
        crate::bundles::bundle([]),
    )
    .await
    .map_err(|e| e.to_string())?;
    let store = site.task_store();
    let root = TaskRecord {
        status: TaskStatus::Succeeded,
        ..flow_record()
    };
    let nested = TaskRecord {
        parent_id: Some(root.id),
        root_id: Some(root.id),
        kind: TaskKind::Flow,
        ..flow_record()
    };
    let unrelated = record();
    let mut children = Vec::new();
    {
        let mut state = store.state.lock().await;
        state
            .tasks
            .extend([root.clone(), nested.clone(), unrelated.clone()]);
        for status in [
            TaskStatus::Pending,
            TaskStatus::Running,
            TaskStatus::Suspended,
        ] {
            let r = TaskRecord {
                status,
                parent_id: Some(nested.id),
                root_id: Some(root.id),
                ..record()
            };
            children.push(r.id);
            state.tasks.push(r);
        }
    }
    let tasks = site.tasks();
    assert!(tasks.cancel_tree(nested.id).await.is_err());
    tasks.cancel(nested.id).await.map_err(|e| e.to_string())?;
    tasks
        .cancel_tree(root.id)
        .await
        .map_err(|e| e.to_string())?;
    for id in children {
        assert!(store.cancellation(id).await.map_err(|e| e.to_string())?);
    }
    assert!(
        !store
            .cancellation(root.id)
            .await
            .map_err(|e| e.to_string())?
    );
    assert!(
        !store
            .cancellation(unrelated.id)
            .await
            .map_err(|e| e.to_string())?
    );
    assert!(matches!(
        store.cancellation(TaskId::new(uuid::Uuid::now_v7())).await,
        Err(TaskRuntimeError::TaskNotFound(_))
    ));
    Ok(())
}

/// Positive retention is a minimum: submission cannot release a due hold.
#[tokio::test]
async fn due_key_requires_sweep() -> Result<(), String> {
    let mut conf = conf();
    conf.lanes =
        vec![TaskLaneConf::new(DEFAULT_TASK_LANE, 2).idempotency_retention(Duration::from_secs(1))];
    let store = MemoryTaskStore::new(32, conf);
    let make = || {
        let mut record = record();
        record.idempotency_key = Some("retained".into());
        record.idempotency_fingerprint = Some("fingerprint".into());
        write(record)
    };
    let initial = store
        .store_tasks(vec![make()])
        .await
        .map_err(|e| e.to_string())?;
    let id = initial
        .first()
        .and_then(|r| r.id())
        .ok_or("missing initial receipt")?;
    store
        .commit_tasks(&[TaskCommit::Cancel { task_id: id }])
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mut state = store.state.lock().await;
    let expiry = state
        .tasks
        .iter()
        .find(|task| task.id == id)
        .and_then(|task| task.idempotency_expires_at)
        .ok_or("missing retained expiry")?;
    let mut staged = Vec::new();
    assert_eq!(
        stage_write(
            &state,
            &mut staged,
            make(),
            expiry,
            &mut Vec::new(),
            &mut 0,
            &mut Default::default()
        )
        .map_err(|e| e.to_string())?,
        TaskReceipt::KeyHeld
    );
    sweep_keys(&mut state, expiry - chrono::Duration::milliseconds(1));
    assert_eq!(
        stage_write(
            &state,
            &mut staged,
            make(),
            expiry,
            &mut Vec::new(),
            &mut 0,
            &mut Default::default()
        )
        .map_err(|e| e.to_string())?,
        TaskReceipt::KeyHeld
    );
    sweep_keys(&mut state, expiry);
    assert!(matches!(
        stage_write(
            &state,
            &mut staged,
            make(),
            expiry,
            &mut Vec::new(),
            &mut 0,
            &mut Default::default()
        )
        .map_err(|e| e.to_string())?,
        TaskReceipt::Queued(_)
    ));
    assert_eq!(
        state
            .tasks
            .iter()
            .find(|task| task.id == id)
            .and_then(|task| task.idempotency_expires_at),
        Some(expiry)
    );
    Ok(())
}
use crate::tasks::{DEFAULT_TASK_LANE, TaskKind, TaskLaneConf};

/// Store-side lane bounds remain authoritative when output batches are smaller than claims.
#[tokio::test]
async fn independent_store_limits() -> Result<(), crate::tasks::store::TestError> {
    let mut configuration = conf();
    configuration.lanes = vec![TaskLaneConf::new(DEFAULT_TASK_LANE, 8).claim_batch_size(3)];
    let store = MemoryTaskStore::new(1, configuration);
    store.initialize().await?;
    let node = uuid::Uuid::from_u128(1);
    store.register_node(&node).await?;
    store
        .store_tasks((0..5).map(|_| write(record())).collect())
        .await?;
    let poll = store.claim_tasks(&node, &[claim()]).await?;
    let tasks = poll
        .lanes
        .into_iter()
        .flat_map(|lane| lane.tasks)
        .collect::<Vec<_>>();
    assert_eq!(tasks.len(), 3);
    let outputs = tasks
        .iter()
        .map(|task| commit(task.id, TaskOutcome::Complete))
        .collect::<Vec<_>>();
    for output in outputs {
        store.commit_tasks(&[output]).await?;
    }
    assert_eq!(
        store
            .claim_tasks(&node, &[claim()])
            .await?
            .lanes
            .first()
            .map(|lane| lane.tasks.len()),
        Some(2)
    );
    Ok(())
}

#[path = "pipeline.rs"]
mod pipeline;

#[path = "all_mixed.rs"]
pub(crate) mod all_mixed;

#[path = "delivery.rs"]
pub(crate) mod delivery;

pub(crate) fn record() -> TaskRecord {
    let now = chrono::Utc::now();
    TaskRecord {
        from_select: false,
        share_role: Default::default(),
        id: TaskId::new(uuid::Uuid::now_v7()),
        parent_id: None,
        root_id: None,
        kind: TaskKind::Work,
        name: "workflow".into(),
        input: "null".into(),
        state: None,
        resume_input: None,
        status: TaskStatus::Pending,
        cancelled: false,
        attempts: 0,
        step_attempts: 0,
        lane: DEFAULT_TASK_LANE.to_string(),
        last_result: None,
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

pub(crate) fn write(record: TaskRecord) -> TaskWrite {
    TaskWrite {
        record,
        initial_delay: None,
    }
}

/// Builds orchestration fixtures without changing ordinary work fixture defaults.
pub(crate) fn flow_record() -> TaskRecord {
    TaskRecord {
        name: "flow".into(),
        kind: TaskKind::Flow,
        ..record()
    }
}

pub(crate) fn conf() -> TaskStoreConf {
    TaskStoreConf {
        max_payload_bytes: crate::tasks::config::DEFAULT_PAYLOAD_BYTES,
        max_all_children: 256,
        handlers: vec![
            ("workflow".into(), TaskKind::Work),
            ("flow".into(), TaskKind::Flow),
        ],
        lanes: vec![TaskLaneConf::new(DEFAULT_TASK_LANE, 8)],
        idempotency: vec![crate::tasks::store::TaskIdempotencyConf {
            handler: "workflow".into(),
            revision: "v1".into(),
        }],
        poll_interval: Duration::from_millis(10),
    }
}

pub(crate) fn claim() -> LaneClaim {
    LaneClaim {
        lane: DEFAULT_TASK_LANE,
        limit: 32,
        owner: None,
    }
}

pub(crate) fn commit(id: TaskId, outcome: TaskOutcome) -> TaskCommit {
    TaskCommit::Outcome {
        from_select: false,
        fanout_bytes: None,
        node_id: uuid::Uuid::from_u128(1),
        attempts: 1,
        task_id: id,
        lane: DEFAULT_TASK_LANE,
        outcome,
        owner_token: None,
    }
}
