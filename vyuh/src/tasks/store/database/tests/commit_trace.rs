use super::super::submit::tx_tests::fixture;
use super::*;
use crate::tasks::store::memory::tests::{claim, conf, flow_record, record, write};
use crate::tasks::{DEFAULT_TASK_LANE, TaskStore as _, TaskWrite};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tracing_subscriber::prelude::*;

#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Count {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "sqlx::query" {
            return;
        }
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
fn sample(c: &Count) -> usize {
    c.0.swap(0, Ordering::Relaxed)
}
fn command(r: &TaskRecord, outcome: TaskOutcome) -> TaskCommit {
    TaskCommit::Outcome {
        from_select: false,
        fanout_bytes: None,
        node_id: r.node_id.unwrap_or_default(),
        attempts: r.attempts,
        owner_token: None,
        lane: DEFAULT_TASK_LANE,
        task_id: r.id,
        outcome,
    }
}
/// Compares actual SQL events for identical ordinary operations at two batch sizes.
/// Run by itself: tracing owns the test process's subscriber.
#[tokio::test]
#[ignore = "isolated SQL trace and disposable backend required"]
async fn ordinary_commit_sql_trace() -> Result<(), String> {
    let (db, site, _) = fixture().await?;
    let store = DbTaskStore::new(
        db.pool().as_sqlx().clone(),
        1024,
        Duration::from_secs(300),
        conf(),
    );
    store.initialize().await.map_err(|e| e.to_string())?;
    let node = uuid::Uuid::now_v7();
    store
        .register_node(&node)
        .await
        .map_err(|e| e.to_string())?;
    let counter = Count::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(counter.clone()))
        .map_err(|e| e.to_string())?;
    for n in [1, 32] {
        for phase in ["work", "spawn", "all"] {
            let writes: Vec<TaskWrite> = (0..n)
                .map(|_| {
                    write(if phase == "work" {
                        record()
                    } else {
                        flow_record()
                    })
                })
                .collect();
            sample(&counter);
            store.store_tasks(writes).await.map_err(|e| e.to_string())?;
            let submission = sample(&counter);
            let poll = store
                .claim_tasks(&node, &[claim()])
                .await
                .map_err(|e| e.to_string())?;
            let claim_count = sample(&counter);
            let cmds: Vec<_> = poll
                .lanes
                .iter()
                .flat_map(|l| &l.tasks)
                .map(|r| {
                    command(
                        r,
                        match phase {
                            "all" => TaskOutcome::All {
                                state: "0".into(),
                                children: vec![write(record())],
                            },
                            "spawn" => TaskOutcome::Spawn {
                                state: "0".into(),
                                child: write(record()),
                            },
                            _ => TaskOutcome::Complete,
                        },
                    )
                })
                .collect();
            assert_eq!(cmds.len(), n);
            store.commit_tasks(&cmds).await.map_err(|e| e.to_string())?;
            let output = sample(&counter);
            let mut child_output = 0;
            if phase != "work" {
                let child = store
                    .claim_tasks(&node, &[claim()])
                    .await
                    .map_err(|e| e.to_string())?;
                let cmds: Vec<_> = child
                    .lanes
                    .iter()
                    .flat_map(|l| &l.tasks)
                    .map(|r| command(r, TaskOutcome::Complete))
                    .collect();
                sample(&counter);
                store.commit_tasks(&cmds).await.map_err(|e| e.to_string())?;
                child_output = sample(&counter);
                let p = store
                    .claim_tasks(&node, &[claim()])
                    .await
                    .map_err(|e| e.to_string())?;
                let cmds: Vec<_> = p
                    .lanes
                    .iter()
                    .flat_map(|l| &l.tasks)
                    .map(|r| command(r, TaskOutcome::Complete))
                    .collect();
                store.commit_tasks(&cmds).await.map_err(|e| e.to_string())?;
            }
            eprintln!(
                "TRACE {phase}/{n} submit={submission} claim={claim_count} flush={output} child_flush={child_output}"
            );
            assert!(submission > 0 && claim_count > 0 && output > 0);
        }
    }
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(|e| e.to_string())
}
