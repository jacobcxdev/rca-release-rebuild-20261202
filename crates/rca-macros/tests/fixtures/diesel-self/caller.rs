//! Checks that a generated draft implements the traits of the caller's own driver.

use super::db::{self, prelude::*};

db::table! {
    notes (id) {
        id -> Integer,
        body -> Text,
    }
}

#[derive(rca_macros::Draft)]
#[diesel(table_name = notes)]
#[draft(name = NoteDraft)]
struct Note {
    id: i32,
    body: String,
}

/// Inserts a draft into the caller's table using a typed query.
pub fn insert(conn: &mut SqliteConnection, id: i32, body: String) -> db::QueryResult<usize> {
    db::insert_into(notes::table)
        .values(NoteDraft::from(Note { id, body }))
        .execute(conn)
}
