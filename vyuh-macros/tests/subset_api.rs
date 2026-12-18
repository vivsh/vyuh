use db::Model as _;
use vyuh::db;

#[vyuh::subset(NoteProjection(title, id), derive(Debug, db::Record), #[table(name = "subset_notes")])]
#[derive(Debug, db::Model)]
#[table(name = "subset_notes")]
struct ModelNote {
    #[column(primary_key)]
    id: i64,
    #[column(name = "display_title")]
    title: String,
    body: String,
}

#[derive(Debug, db::Record)]
#[table(name = "subset_notes")]
struct Handwritten {
    #[column(name = "display_title")]
    title: String,
    #[column(primary_key)]
    id: i64,
}

/// Generated projections use exactly the same Mool plan as a handwritten Record.
#[test]
fn projection_matches_record() -> Result<(), db::QueryError> {
    let table = ModelNote::table();
    let generated = db::from(&table).all::<NoteProjection>().plan()?;
    let handwritten = db::from(&table).all::<Handwritten>().plan()?;
    assert_eq!(generated.sql, handwritten.sql);
    assert_eq!(generated.total_bind_count, handwritten.total_bind_count);
    assert!(generated.sql.contains("display_title"));
    assert!(!generated.sql.contains("body"));
    Ok(())
}

#[test]
fn compile_diagnostics() {
    let tests = trybuild::TestCases::new();
    tests.pass("tests/ui/subset/pass.rs");
    tests.compile_fail("tests/ui/subset/fail_*.rs");
}
