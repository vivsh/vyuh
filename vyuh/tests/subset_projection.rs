#![cfg(feature = "sqlite")]

use vyuh::db::{self, DbSession, Model};

#[vyuh::subset(Summary(title, id), derive(Debug, PartialEq, db::Record), #[table(name = "subset_notes")])]
#[derive(db::Model)]
#[table(name = "subset_notes")]
struct Note {
    #[column(primary_key)]
    id: i64,
    #[column(name = "display_title")]
    title: String,
    body: String,
}

/// Exercise actual column selection and typed decoding against a disposable SQLite database.
#[tokio::test]
async fn subset_query() -> Result<(), db::DbError> {
    let conf = db::DbConf::from_url("sqlite::memory:?max=1")?;
    let mut pool = db::DbPool::from_conf(&conf).await?;
    pool.execute(db::Statement::raw(
        "CREATE TABLE subset_notes (id INTEGER PRIMARY KEY, display_title TEXT NOT NULL, body TEXT NOT NULL)",
    )).await?;
    let table = Note::table();
    db::from(&table)
        .insert(&Note {
            id: 1,
            title: "hello".into(),
            body: "private".into(),
        })
        .exec(&mut pool)
        .await?;
    let summary = db::from(&table).one::<Summary>().exec(&mut pool).await?;
    assert_eq!(
        summary,
        Summary {
            title: "hello".into(),
            id: 1
        }
    );
    Ok(())
}
