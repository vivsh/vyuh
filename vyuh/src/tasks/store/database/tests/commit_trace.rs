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
        if std::env::var_os("VYUH_TEST_SQL_SHAPES").is_some() {
            event.record(&mut StatementShape);
        }
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
struct StatementShape;
impl tracing::field::Visit for StatementShape {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if matches!(field.name(), "db.statement" | "summary") {
            // Hash the SQL text, never the bound values or the measured duration.
            use std::hash::{DefaultHasher, Hash, Hasher};
            let mut digest = DefaultHasher::new();
            format!("{value:?}").hash(&mut digest);
            eprintln!("SQL_SHAPE {:016x}", digest.finish());
        }
    }
}
fn sample(c: &Count) -> usize {
    c.0.swap(0, Ordering::Relaxed)
}

/// An actual Work extractor reads nothing on injection and issues one SELECT per observation.
#[tokio::test]
#[ignore = "run alone: installs a SQL trace subscriber"]
async fn cancellation_observation_trace() -> Result<(), String> {
    use crate::callables::{DataBox, FromContextParts};
    use crate::tasks::{Cancellation, WorkContext};
    let (db, site, _) = fixture().await?;
    let row = record();
    db::from(&DbTaskStore::table())
        .insert(&TaskRow::from(row.clone()))
        .exec(&mut db.pool().clone())
        .await
        .map_err(|e| e.to_string())?;
    let context = WorkContext {
        site: site.site().clone(),
        record: Arc::new(row),
        payload: DataBox::new(()),
        operation_id: crate::OperationId::new(),
    };
    let counter = Count::default();
    let diagnostics = tracing_subscriber::fmt::layer()
        .with_test_writer()
        .with_filter(tracing_subscriber::filter::filter_fn(|meta| {
            meta.target() == "sqlx::query"
        }));
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(counter.clone())
            .with(diagnostics),
    )
    .map_err(|e| e.to_string())?;
    // Measure task SQL on an established site connection, not driver session setup.
    assert!(
        !site
            .site()
            .task_store()
            .cancellation(context.record.id)
            .await
            .map_err(|e| e.to_string())?
    );
    sample(&counter);
    let observed = Cancellation::from_context_parts(&context).map_err(|e| e.to_string())?;
    assert_eq!(sample(&counter), 0);
    assert!(!observed.is_cancelled().await.map_err(|e| e.to_string())?);
    assert_eq!(sample(&counter), 1);
    site.site()
        .tasks()
        .cancel(context.record.id)
        .await
        .map_err(|e| e.to_string())?;
    #[cfg(feature = "sqlite")]
    {
        assert_eq!(sample(&counter), 2, "one cancellation read and write");
        site.site()
            .tasks()
            .cancel(context.record.id)
            .await
            .map_err(|e| e.to_string())?;
        assert_eq!(sample(&counter), 1, "terminal task only needs a read");
    }
    #[cfg(not(feature = "sqlite"))]
    sample(&counter);
    assert!(observed.is_cancelled().await.map_err(|e| e.to_string())?);
    assert_eq!(sample(&counter), 1);
    site.shutdown_and_wait().await;
    db.teardown().await.map_err(|e| e.to_string())
}
fn command(r: &TaskRecord, outcome: TaskOutcome) -> TaskCommit {
    TaskCommit::Outcome {
        from_select: r.from_select,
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
        for phase in ["work", "spawn", "all", "select"] {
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
                            "select" => TaskOutcome::Select {
                                state: "0".into(),
                                children: vec![write(record())],
                            },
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
                if phase == "select" {
                    for cmd in cmds {
                        store
                            .commit_tasks(&[cmd])
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                } else {
                    store.commit_tasks(&cmds).await.map_err(|e| e.to_string())?;
                }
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
