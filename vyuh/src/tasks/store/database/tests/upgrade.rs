use super::*;
use db::gaman::{Migration, OfflinePlanner};

/// The affinity upgrade changes only non-Running ownership, retaining every durable task byte.
#[tokio::test]
#[cfg(feature = "sqlite")]
async fn sqlite_local_sticky_upgrade() -> Result<(), String> {
    let pool = db::sqlx::SqlitePool::connect("sqlite::memory:")
        .await
        .map_err(|e| e.to_string())?;
    let mut migrations = history()?;
    let upgrade = migrations.pop().ok_or("missing local upgrade")?;
    let mut prior = Vec::new();
    for migration in &migrations {
        apply(&pool, &prior, migration).await?;
        prior.push(migration.clone());
    }
    let owner = uuid::Uuid::now_v7();
    seed_affinity(&pool, owner).await?;
    let projection = "SELECT id, status, attempts, step_attempts, state, resume_input,
        last_result, ready_at, created_at, updated_at, waiting_children, remaining_completions
        FROM vyuh_tasks ORDER BY id";
    let before = db::sqlx::query(projection)
        .fetch_all(&pool)
        .await
        .map_err(|e| e.to_string())?;
    apply(&pool, &prior, &upgrade).await?;
    let after = db::sqlx::query(projection)
        .fetch_all(&pool)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(before.len(), after.len());
    for (old, new) in before.iter().zip(&after) {
        assert_checkpoint(old, new)?;
    }
    let rows: Vec<(i16, Option<uuid::Uuid>)> =
        db::sqlx::query_as("SELECT status,node_id FROM vyuh_tasks")
            .fetch_all(&pool)
            .await
            .map_err(|e| e.to_string())?;
    assert_eq!(rows.len(), 5);
    for (status, node) in rows {
        assert_eq!(node, (status == 1).then_some(owner));
    }
    Ok(())
}

#[cfg(feature = "mysql")]
/// Rehearses the offline widening on an isolated connection-local predecessor table.
/// Previously stored bytes must survive, and each migrated column must accept 1 MiB.
#[tokio::test]
#[ignore = "requires a disposable MySQL or MariaDB URL"]
async fn payload_widening_preserves_rows() -> Result<(), String> {
    use db::sqlx::Connection as _;
    let url = std::env::var("VYUH_TOPIC_TEST_URL").map_err(|e| e.to_string())?;
    let mut conn = db::sqlx::MySqlConnection::connect(&url)
        .await
        .map_err(|e| e.to_string())?;
    for sql in [
        "CREATE TEMPORARY TABLE vyuh_tasks (input TEXT NOT NULL,state TEXT NULL,resume_input TEXT NULL,last_result TEXT NULL)",
        "INSERT INTO vyuh_tasks VALUES ('old','checkpoint',NULL,'{\"Ok\":null}')",
    ] {
        db::sqlx::query(db::sqlx::AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .map_err(|e| e.to_string())?;
    }
    let (old, topics) = topic_migration()?;
    let planner =
        OfflinePlanner::new(dialect()).from_migrations(vec![old, topics, sharing_migration()?]);
    let mut widening = Migration::from_yaml_str(include_str!(
        "../../../../../migrations/task_protocol/mysql/0021_payload_capacity.yaml"
    ))
    .map_err(|e| e.to_string())?;
    widening.id = "0021_payload_capacity".into();
    for sql in planner
        .sql_migrate(&[widening])
        .map_err(|e| e.to_string())?
    {
        db::sqlx::query(db::sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut conn)
            .await
            .map_err(|e| e.to_string())?;
    }
    let old: (String, String, Option<String>, String) =
        db::sqlx::query_as("SELECT input,state,resume_input,last_result FROM vyuh_tasks")
            .fetch_one(&mut conn)
            .await
            .map_err(|e| e.to_string())?;
    assert_eq!(
        old,
        (
            "old".into(),
            "checkpoint".into(),
            None,
            r#"{"Ok":null}"#.into()
        )
    );
    let big = "é".repeat(1 << 19);
    db::sqlx::query("INSERT INTO vyuh_tasks VALUES (?,?,?,?)")
        .bind(&big)
        .bind(&big)
        .bind(&big)
        .bind(&big)
        .execute(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
    let wide:(String,String,String,String)= db::sqlx::query_as("SELECT input,state,resume_input,last_result FROM vyuh_tasks WHERE resume_input IS NOT NULL").fetch_one(&mut conn).await.map_err(|e|e.to_string())?;
    for column in [&wide.0, &wide.1, &wide.2, &wide.3] {
        assert_eq!(column, &big);
    }
    Ok(())
}

/// Seeds each lifecycle status with legacy ownership and nontrivial checkpoint/join data.
#[cfg(feature = "sqlite")]
async fn seed_affinity(pool: &db::sqlx::SqlitePool, owner: uuid::Uuid) -> Result<(), String> {
    db::sqlx::query("INSERT INTO vyuh_task_nodes VALUES (?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)")
        .bind(owner)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    for status in 0..5_i16 {
        db::sqlx::query(
            "INSERT INTO vyuh_tasks
            (id,name,input,status,attempts,step_attempts,node_id,ready_at,created_at,updated_at,
             state,resume_input,last_result,waiting_children,remaining_completions)
            VALUES (?,'fixture','null',?,17,3,?,'2099-01-01','2000-01-01','2001-01-01',
             '{\"step\":1}','{\"Ok\":42}','{\"Ok\":null}','[]',0)",
        )
        .bind(uuid::Uuid::now_v7())
        .bind(status)
        .bind(owner)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}
/// Reconstructs only the predecessor schema; no legacy runtime adapter is retained.
fn predecessor() -> Result<db::Schema, String> {
    let mut schema = owner_schema()?;
    let mut runtime = schema
        .tables
        .remove("vyuh_task_nodes")
        .ok_or("missing nodes")?;
    runtime.name = "vyuh_task_runtime".into();
    runtime
        .columns
        .retain(|column| column.name != "heartbeat_at");
    let clock = runtime
        .columns
        .iter_mut()
        .find(|c| c.name == "started_at")
        .ok_or("missing clock")?;
    clock.name = "updated_at".into();
    runtime.primary_key = None;
    runtime
        .columns
        .push(column("policy_fingerprint", "varchar(64)", false));
    schema.tables.insert(runtime.name.clone(), runtime);
    restore_task_columns(&mut schema)?;
    schema
        .tables
        .get_mut("vyuh_task_lane_rates")
        .ok_or("missing rates")?
        .columns
        .push(column("policy_fingerprint", "varchar(64)", false));
    schema.prepare_loaded(dialect()).map_err(|e| e.to_string())
}

/// Reconstructs the 0017 owner-table schema for historical and key-hold rehearsals.
pub(super) fn owner_schema() -> Result<db::Schema, String> {
    let mut schema = before_topics()?;
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    {
        let tasks = schema.tables.get_mut("vyuh_tasks").ok_or("missing tasks")?;
        tasks
            .columns
            .retain(|column| column.name != "idempotency_held");
        tasks.indexes.retain(|index| {
            !matches!(
                index.name.as_str(),
                "idx_vyuh_tasks_held_key" | "idx_vyuh_tasks_held_expiry"
            )
        });
        let mut owner = db::schema()
            .model::<crate::tasks::store::database::model::TaskIdempotencyRow>()
            .build()
            .map_err(|e| e.to_string())?;
        let mut table = owner
            .tables
            .remove("vyuh_task_idempotency")
            .ok_or("missing owners")?;
        append_idempotency_indexes(&mut table);
        schema.tables.insert(table.name.clone(), table);
    }
    schema.prepare_loaded(dialect()).map_err(|e| e.to_string())
}

/// Reconstructs the immediate predecessor without altering earlier ledger identities.
pub(super) fn before_topics() -> Result<db::Schema, String> {
    let mut schema = task_schema().map_err(|e| e.to_string())?;
    schema.tables.remove("vyuh_task_waits");
    #[cfg(feature = "mysql")]
    for field in &mut schema
        .tables
        .get_mut("vyuh_tasks")
        .ok_or("missing tasks")?
        .columns
    {
        if matches!(
            field.name.as_str(),
            "input" | "state" | "resume_input" | "last_result"
        ) {
            field.col_type = "text".into();
        }
    }
    let tasks = schema.tables.get_mut("vyuh_tasks").ok_or("missing tasks")?;
    tasks
        .columns
        .retain(|column| !matches!(column.name.as_str(), "wait_topic" | "share_role"));
    tasks
        .indexes
        .retain(|index| index.name != "idx_vyuh_tasks_wait_topic");
    schema.prepare_loaded(dialect()).map_err(|e| e.to_string())
}

/// Resolves the topic migration from the schema head of the selected backend.
fn topic_migration() -> Result<(Migration, Migration), String> {
    #[cfg(feature = "postgres")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/postgres/0019_task_topic_waits.yaml");
    #[cfg(feature = "sqlite")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/sqlite/0019_task_topic_waits.yaml");
    #[cfg(feature = "mysql")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/mysql/0019_task_topic_waits.yaml");
    let mut next = Migration::from_yaml_str(yaml).map_err(|e| e.to_string())?;
    next.id = "0019_task_topic_waits".into();
    let mut previous = OfflinePlanner::new(dialect())
        .make_migration(before_topics()?, &[])
        .map_err(|e| e.to_string())?
        .ok_or("missing predecessor")?;
    previous.id = next
        .dependencies
        .first()
        .ok_or("missing predecessor name")?
        .clone();
    Ok((previous, next))
}

fn sharing_migration() -> Result<Migration, String> {
    #[cfg(feature = "postgres")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/postgres/0020_task_share_role.yaml");
    #[cfg(feature = "mysql")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/mysql/0020_task_share_role.yaml");
    #[cfg(feature = "sqlite")]
    let yaml =
        include_str!("../../../../../migrations/task_protocol/sqlite/0020_task_share_role.yaml");
    let mut migration = Migration::from_yaml_str(yaml).map_err(|e| e.to_string())?;
    migration.id = "0020_task_share_role".into();
    Ok(migration)
}

/// Ensures topic and share-role entries replay exactly to the desired schema.
#[test]
fn publication_upgrade() -> Result<(), String> {
    let (previous, next) = topic_migration()?;
    let history = vec![previous, next, sharing_migration()?];
    #[cfg(feature = "mysql")]
    let history = {
        let mut history = history;
        let mut widening = Migration::from_yaml_str(include_str!(
            "../../../../../migrations/task_protocol/mysql/0021_payload_capacity.yaml"
        ))
        .map_err(|e| e.to_string())?;
        widening.id = "0021_payload_capacity".into();
        history.push(widening);
        history
    };
    let planner = OfflinePlanner::new(dialect()).from_migrations(history);
    let desired = task_schema().map_err(|e| e.to_string())?;
    if let Some(diff) = planner
        .make_migration(desired, &[])
        .map_err(|e| e.to_string())?
    {
        return Err(diff.to_yaml_string().map_err(|e| e.to_string())?);
    }
    Ok(())
}

/// Applies the real additive upgrade and checks that preexisting suspensions get no topic.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn publication_upgrade_keeps_suspension() -> Result<(), String> {
    let pool = db::sqlx::SqlitePool::connect("sqlite::memory:")
        .await
        .map_err(|e| e.to_string())?;
    let (old, next) = topic_migration()?;
    apply(&pool, &[], &old).await?;
    db::sqlx::query(
        "INSERT INTO vyuh_tasks (id, name, input, status, attempts, created_at, updated_at, state)
        VALUES (randomblob(16),'legacy','null',2,1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'42')",
    )
    .execute(&pool)
    .await
    .map_err(|e| e.to_string())?;
    apply(&pool, std::slice::from_ref(&old), &next).await?;
    apply(&pool, &[old, next], &sharing_migration()?).await?;
    let actual: (i16, String, Option<Vec<u8>>, i16) =
        db::sqlx::query_as("SELECT status, state, wait_topic, share_role FROM vyuh_tasks")
            .fetch_one(&pool)
            .await
            .map_err(|e| e.to_string())?;
    assert_eq!(actual, (2, "42".into(), None, 0));
    Ok(())
}

/// Restores the old ownership columns and readiness indexes in test-only schema scratch.
fn restore_task_columns(schema: &mut db::Schema) -> Result<(), String> {
    let tasks = schema.tables.get_mut("vyuh_tasks").ok_or("missing tasks")?;
    tasks.columns.retain(|column| column.name != "node_id");
    tasks.foreign_keys.clear();
    tasks.indexes.retain(|index| {
        !matches!(
            index.name.as_str(),
            "idx_vyuh_tasks_node" | "idx_vyuh_tasks_owned_ready"
        )
    });
    for index in &mut tasks.indexes {
        if index.name == "idx_vyuh_tasks_lane_pending_ready" {
            index.columns = ["lane_name", "status", "ready_at", "created_at", "id"]
                .map(str::to_owned)
                .to_vec();
            index.predicate = if cfg!(feature = "mysql") {
                None
            } else {
                Some("status = 0".into())
            };
        }
    }
    let mut lease = tasks
        .columns
        .iter()
        .find(|c| c.name == "ready_at")
        .cloned()
        .ok_or("missing readiness")?;
    lease.name = "leased_until".into();
    tasks.columns.extend([
        lease,
        column("locked_by", "text", true),
        column("lease_duration_ms", "bigint", true),
    ]);
    tasks.indexes.push(index(
        "idx_vyuh_tasks_lane_running_lease",
        &["lane_name", "status", "leased_until", "id"],
        false,
        if cfg!(feature = "mysql") {
            None
        } else {
            Some("status = 1")
        },
    ));
    Ok(())
}

fn column(name: &str, kind: &str, nullable: bool) -> db::schema::Column {
    db::schema::Column {
        name: name.into(),
        col_type: kind.into(),
        nullable,
        ..Default::default()
    }
}

/// Loads immutable appended migration identities using the selected backend only.
fn templates() -> Result<Vec<Migration>, String> {
    #[cfg(feature = "postgres")]
    let source = [
        include_str!("../../../../../migrations/task_protocol/postgres/0013_reset_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/postgres/0014_node_pipeline.yaml"),
        include_str!("../../../../../migrations/task_protocol/postgres/0015_sticky_flows.yaml"),
        include_str!("../../../../../migrations/task_protocol/postgres/0016_sticky_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/postgres/0017_local_sticky.yaml"),
    ];
    #[cfg(feature = "sqlite")]
    let source = [
        include_str!("../../../../../migrations/task_protocol/sqlite/0013_reset_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/sqlite/0014_node_pipeline.yaml"),
        include_str!("../../../../../migrations/task_protocol/sqlite/0015_sticky_flows.yaml"),
        include_str!("../../../../../migrations/task_protocol/sqlite/0016_sticky_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/sqlite/0017_local_sticky.yaml"),
    ];
    #[cfg(feature = "mysql")]
    let source = [
        include_str!("../../../../../migrations/task_protocol/mysql/0013_reset_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/mysql/0014_node_pipeline.yaml"),
        include_str!("../../../../../migrations/task_protocol/mysql/0015_sticky_flows.yaml"),
        include_str!("../../../../../migrations/task_protocol/mysql/0016_sticky_tasks.yaml"),
        include_str!("../../../../../migrations/task_protocol/mysql/0017_local_sticky.yaml"),
    ];
    source
        .into_iter()
        .zip([
            "0013_reset_tasks",
            "0014_node_pipeline",
            "0015_sticky_flows",
            "0016_sticky_tasks",
            "0017_local_sticky",
        ])
        .map(|(yaml, id)| {
            let mut migration = Migration::from_yaml_str(yaml).map_err(|e| e.to_string())?;
            migration.id = id.into();
            Ok(migration)
        })
        .collect()
}

/// A synthetic predecessor ledger gives SQLite its required complete rebuild context.
fn history() -> Result<Vec<Migration>, String> {
    let planner = OfflinePlanner::new(dialect());
    let mut base = planner
        .make_migration(predecessor()?, &[])
        .map_err(|e| e.to_string())?
        .ok_or("missing predecessor")?;
    base.id = "0012_flow_factories_protocol".into();
    base.dependencies.clear();
    let mut history = vec![base];
    history.extend(templates()?);
    Ok(history)
}

/// Appended ledger operations exactly reach the desired node-owned schema on each backend.
#[test]
fn pipeline_upgrade_matches_schema() -> Result<(), String> {
    let history = history()?;
    let planner = OfflinePlanner::new(dialect()).from_migrations(history.clone());
    let diff = planner
        .make_migration(owner_schema()?, &[])
        .map_err(|e| format!("{e:?}"))?;
    if let Some(diff) = diff {
        return Err(diff.to_yaml_string().map_err(|e| e.to_string())?);
    }
    let mut prior = Vec::new();
    for migration in history {
        let sql = OfflinePlanner::new(dialect())
            .from_migrations(prior.clone())
            .sql_migrate(std::slice::from_ref(&migration))
            .map_err(|e| e.to_string())?;
        assert!(!sql.is_empty());
        prior.push(migration);
    }
    Ok(())
}

/// SQLite applies a destructive task reset while preserving unrelated durable coordination.
#[tokio::test]
#[cfg(feature = "sqlite")]
async fn sqlite_pipeline_upgrade() -> Result<(), String> {
    let pool = db::sqlx::SqlitePool::connect("sqlite::memory:")
        .await
        .map_err(|e| e.to_string())?;
    let history = history()?;
    let base = history.first().ok_or("missing predecessor")?;
    apply(&pool, &[], base).await?;
    seed(&pool).await?;
    let mut prior = vec![base.clone()];
    for migration in history.iter().skip(1) {
        apply(&pool, &prior, migration).await?;
        prior.push(migration.clone());
    }
    verify_reset(&pool).await?;
    verify_ownership(&pool).await?;
    Ok(())
}

/// Executes one migration atomically; a failed statement cannot leave an acknowledged reset.
#[tokio::test]
#[cfg(feature = "sqlite")]
async fn sqlite_reset_rolls_back_on_failure() -> Result<(), String> {
    let pool = db::sqlx::SqlitePool::connect("sqlite::memory:")
        .await
        .map_err(|e| e.to_string())?;
    let history = history()?;
    let base = history.first().ok_or("missing predecessor")?;
    apply(&pool, &[], base).await?;
    seed(&pool).await?;
    let mut reset = history.get(1).cloned().ok_or("missing reset")?;
    let failure = Migration::from_yaml_str(
        "operations:\n  - type: statement\n    up: INSERT INTO missing_upgrade_guard VALUES (1)\n",
    )
    .map_err(|e| e.to_string())?;
    reset.operations.extend(failure.operations);
    assert!(
        apply(&pool, std::slice::from_ref(base), &reset)
            .await
            .is_err()
    );
    for (table, expected) in [("vyuh_tasks", 5), ("vyuh_task_idempotency", 1)] {
        let count: i64 = db::sqlx::query_scalar(db::sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .fetch_one(&pool)
        .await
        .map_err(|e| e.to_string())?;
        assert_eq!(count, expected);
    }
    Ok(())
}

/// Applies migration SQL with predecessor context and an atomic acknowledgement boundary.
#[cfg(feature = "sqlite")]
async fn apply(
    pool: &db::sqlx::SqlitePool,
    prior: &[Migration],
    migration: &Migration,
) -> Result<(), String> {
    let sql = OfflinePlanner::new(dialect())
        .from_migrations(prior.to_vec())
        .sql_migrate(std::slice::from_ref(migration))
        .map_err(|e| e.to_string())?;
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    for statement in sql {
        db::sqlx::query(db::sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("{e}: {statement}"))?;
    }
    tx.commit().await.map_err(|e| e.to_string())
}

/// Seeds every legacy task status plus coordination data that must not be reset.
#[cfg(feature = "sqlite")]
async fn seed(pool: &db::sqlx::SqlitePool) -> Result<(), String> {
    for status in 0..5i16 {
        db::sqlx::query("INSERT INTO vyuh_tasks (id,name,input,status,attempts,created_at,updated_at,locked_by,state,resume_input,last_result,waiting_children) VALUES (?,'old','null',?,2,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'old-owner','42','{\"Ok\":1}','{\"Ok\":2}','[]')")
            .bind(uuid::Uuid::now_v7()).bind(status).execute(pool).await.map_err(|e| e.to_string())?;
    }
    for statement in [
        "INSERT INTO vyuh_task_lane_rates (id,lane_name,policy_fingerprint,tokens_micros,updated_at) VALUES (randomblob(16),'default','old',1234,'2000-01-01 00:00:00')",
        "INSERT INTO vyuh_task_runtime (id,policy_fingerprint,updated_at) VALUES (randomblob(16),'old',CURRENT_TIMESTAMP)",
        "INSERT INTO vyuh_schedules (name,last_submitted_at,updated_at) VALUES ('daily','2000-01-01 00:00:00','2000-01-01 00:00:00')",
        "INSERT INTO vyuh_task_idempotency (id,task_name,key_value,task_id,fingerprint,created_at,updated_at) SELECT randomblob(16),'old','key',id,'old',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP FROM vyuh_tasks LIMIT 1",
        "INSERT INTO vyuh_task_lane_locks (lane_name,phase,flushing,generation,created_at,updated_at) VALUES ('gpu',2,false,7,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)",
    ] {
        db::sqlx::query(statement)
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Old tasks and reservations are gone; schedules, rate balances and lane phases are retained.
#[cfg(feature = "sqlite")]
async fn verify_reset(pool: &db::sqlx::SqlitePool) -> Result<(), String> {
    for table in ["vyuh_tasks", "vyuh_task_idempotency", "vyuh_task_nodes"] {
        let count: i64 = db::sqlx::query_scalar(db::sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table}"
        )))
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
        assert_eq!(count, 0);
    }
    let tokens: i64 = db::sqlx::query_scalar("SELECT tokens_micros FROM vyuh_task_lane_rates")
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(tokens, 1234);
    let phase: i16 = db::sqlx::query_scalar("SELECT phase FROM vyuh_task_lane_locks")
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(phase, 2);
    let cursor: String = db::sqlx::query_scalar("SELECT last_submitted_at FROM vyuh_schedules")
        .fetch_one(pool)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(cursor, "2000-01-01 00:00:00");
    let integrity: Option<String> = db::sqlx::query_scalar("PRAGMA foreign_key_check")
        .fetch_optional(pool)
        .await
        .map_err(|e| e.to_string())?;
    assert!(integrity.is_none());
    Ok(())
}

/// The upgraded schema rejects absent owners and clears ownership when a node is retired.
#[cfg(feature = "sqlite")]
async fn verify_ownership(pool: &db::sqlx::SqlitePool) -> Result<(), String> {
    let node = uuid::Uuid::now_v7();
    let task = uuid::Uuid::now_v7();
    let insert = "INSERT INTO vyuh_tasks (id,name,input,status,attempts,node_id,created_at,updated_at) VALUES (?,'new','null',1,1,?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)";
    assert!(
        db::sqlx::query(insert)
            .bind(task)
            .bind(node)
            .execute(pool)
            .await
            .is_err()
    );
    db::sqlx::query("INSERT INTO vyuh_task_nodes VALUES (?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)")
        .bind(node)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    db::sqlx::query(insert)
        .bind(task)
        .bind(node)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    db::sqlx::query("DELETE FROM vyuh_task_nodes WHERE id = ?")
        .bind(node)
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    let owner: Option<uuid::Uuid> =
        db::sqlx::query_scalar("SELECT node_id FROM vyuh_tasks WHERE id = ?")
            .bind(task)
            .fetch_one(pool)
            .await
            .map_err(|e| e.to_string())?;
    assert!(owner.is_none());
    Ok(())
}

/// Compares every persisted checkpoint field without allowing a missing column to panic.
#[cfg(feature = "sqlite")]
fn assert_checkpoint(
    old: &db::sqlx::sqlite::SqliteRow,
    new: &db::sqlx::sqlite::SqliteRow,
) -> Result<(), String> {
    use db::sqlx::Row as _;
    for field in [
        "state",
        "resume_input",
        "last_result",
        "ready_at",
        "created_at",
        "updated_at",
        "waiting_children",
    ] {
        assert_eq!(
            old.try_get::<String, _>(field).map_err(|e| e.to_string())?,
            new.try_get::<String, _>(field).map_err(|e| e.to_string())?
        );
    }
    for field in [
        "status",
        "attempts",
        "step_attempts",
        "remaining_completions",
    ] {
        assert_eq!(
            old.try_get::<i64, _>(field).map_err(|e| e.to_string())?,
            new.try_get::<i64, _>(field).map_err(|e| e.to_string())?
        );
    }
    Ok(())
}
