//! Builds a typed query using only the application's database library.

// Generated schema modules use the absolute crate path `::diesel`.
extern crate app_db as diesel;

use diesel::prelude::*;

diesel::table! {
    tags (id) {
        id -> Integer,
        label -> Text,
    }
}

/// Reads a label through the driver re-exported by the application.
pub fn label(conn: &mut SqliteConnection, id: i32) -> diesel::QueryResult<String> {
    tags::table.find(id).select(tags::label).first(conn)
}
