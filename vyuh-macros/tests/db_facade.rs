use schemars::JsonSchema;
use vyuh::db;
use vyuh::prelude::embed_migrations;

static ROOT_MIGRATIONS: db::EmbeddedMigrations = embed_migrations!("tests/fixtures/migrations");
static CRATE_MIGRATIONS: db::EmbeddedMigrations =
    db::embed_migrations!("tests/fixtures/migrations");

#[derive(Debug, Clone, db::Model)]
#[table(name = "notes")]
struct Note {
    #[column(primary_key)]
    id: i64,
    title: String,
}

#[derive(Debug, Clone, db::Record, db::ManagedRecord)]
struct NoteRow {
    id: i64,
    title: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, db::SqlEnum)]
#[sql_enum(rename_all = "snake_case")]
enum NoteStatus {
    Draft,
    Published,
}

#[derive(Debug, Clone, db::Filterable)]
#[filter(model = Note)]
struct NoteFilter {
    title: Option<String>,
}

#[derive(Debug, Clone, db::SortKey)]
#[sort(model = Note)]
enum NoteSort {
    Title,
}

#[derive(JsonSchema)]
struct CreateNote {
    title: String,
}

/// Verifies every supported Mool macro resolves through Vyuh without a direct Mool dependency.
#[test]
fn facade_derives_compile_without_mool() {
    assert_model::<Note>();
    assert_record::<NoteRow>();
    assert_managed_record::<NoteRow>();
    assert_filterable::<NoteFilter>();
    assert_sort_key::<NoteSort>();
    assert_sql_enum::<NoteStatus>();
    assert_schema::<CreateNote>();
    let root = db::root_migration(&ROOT_MIGRATIONS);
    let child = db::crate_migration("notes", &CRATE_MIGRATIONS);

    let filter = NoteFilter { title: None };
    let input = CreateNote {
        title: "note".to_string(),
    };
    assert!(filter.title.is_none());
    assert_eq!(input.title, "note");
    assert_eq!(root.namespace(), None);
    assert_eq!(child.namespace(), Some("notes"));
}

fn assert_model<T: db::Model>() {}

fn assert_record<T: db::Record>() {}

fn assert_managed_record<T: db::ManagedRecord>() {}

fn assert_filterable<T: db::Filterable>() {}

fn assert_sort_key<T: db::SortKey>() {}

fn assert_sql_enum<T: db::SqlEnum>() {}

fn assert_schema<T: JsonSchema>() {}

#[derive(db::Model, db::ManagedRecord)]
#[table(name = "reports")]
struct Report {
    #[column(primary_key)]
    id: i64,
    revision: i64,
    #[column(json)]
    metadata: Option<db::serde_json::Value>,
}

/// The macro consumer has no direct Mool, Gaman, SQLx or serde_json dependency.
#[test]
fn managed_json_nulls() -> Result<(), db::ManagedRecordError> {
    let values = |metadata| {
        db::ManagedRecord::managed_values(&Report {
            id: 1,
            revision: 1,
            metadata,
        })
    };
    let absent = values(None)?;
    assert!(
        absent
            .get("metadata")
            .is_some_and(db::ManagedValue::is_null)
    );
    let document = values(Some(db::serde_json::Value::Null))?;
    assert_eq!(
        document.get("metadata"),
        Some(&db::ManagedValue::json_null())
    );
    Ok(())
}

/// The PostgreSQL conflict predicate resolves both column identities through Vyuh.
#[test]
fn guarded_upsert() -> Result<(), db::QueryError> {
    use vyuh::db::Model as _;
    let reports = Report::table();
    let row = Report {
        id: 1,
        revision: 2,
        metadata: None,
    };
    let plan = db::from(&reports)
        .upsert_many(&[row], &reports.id)
        .update_if(reports.revision.lt(db::excluded(&reports.revision)))
        .single_statement()
        .plan()?;
    assert!(
        plan.sql
            .contains("WHERE (reports.revision < EXCLUDED.revision)")
    );
    Ok(())
}
