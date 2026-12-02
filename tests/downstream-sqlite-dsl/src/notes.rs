//! Declares the schema and models in an application module, not the crate root.

use r#gen::diesel::{
    self,
    deserialize::{self, FromSql, FromSqlRow},
    expression::AsExpression,
    prelude::*,
    query_builder::QueryId,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{BigInt, SqlType},
    sqlite::{Sqlite, SqliteValue},
};
use r#gen::diesel_migrations::{self, EmbeddedMigrations, MigrationHarness, embed_migrations};
use r#gen::fts::{self, Pattern};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

/// An application SQL type stored as a SQLite integer.
#[derive(Debug, QueryId, SqlType)]
#[diesel(sqlite_type(name = "Long"))]
pub struct NoteKey;

diesel::table! {
    use r#gen::diesel::sql_types::Text;
    use super::NoteKey;
    notes (id) {
        id -> NoteKey,
        title -> Text,
    }
}

diesel::table! {
    search (rowid) {
        rowid -> BigInt,
        #[sql_name = "search"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
    }
}

#[derive(Debug, AsExpression, FromSqlRow)]
#[diesel(sql_type = NoteKey)]
struct Key(i64);

impl ToSql<NoteKey, Sqlite> for Key {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(self.0);
        Ok(IsNull::No)
    }
}

impl FromSql<NoteKey, Sqlite> for Key {
    fn from_sql(value: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        <i64 as FromSql<BigInt, Sqlite>>::from_sql(value).map(Self)
    }
}

#[derive(Debug, Queryable, Selectable, r#gen::Draft)]
#[diesel(table_name = notes)]
#[draft(name = NewNote)]
struct Note {
    id: Key,
    title: String,
}

pub(super) fn exercise() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut connection = SqliteConnection::establish(":memory:")?;
    let applied = connection.run_pending_migrations(MIGRATIONS)?;
    assert_eq!(applied.len(), 1);
    assert!(connection.run_pending_migrations(MIGRATIONS)?.is_empty());

    for (id, title) in [(11, "green fern"), (12, "blue moss")] {
        diesel::insert_into(notes::table)
            .values(NewNote {
                id: Key(id),
                title: title.into(),
            })
            .execute(&mut connection)?;
    }
    let note = notes::table
        .find(Key(12))
        .select(Note::as_select())
        .first::<Note>(&mut connection)?;
    assert_eq!((note.id.0, note.title.as_str()), (12, "blue moss"));

    let index = fts::index(search::cursor, search::rank);
    let hits = search::table
        .filter(index.matches(Pattern::Phrase("fern")))
        .filter(index.weighted([fts::weight(search::title, 4.0)]))
        .select((search::rowid, index.highlight(search::title, "<", ">")?))
        .load::<(i64, Option<String>)>(&mut connection)?;
    assert_eq!(hits, [(11, Some("green <fern>".to_owned()))]);
    Ok(())
}
