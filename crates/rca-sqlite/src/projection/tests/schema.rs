//! Checks which SQLite layouts and metadata answers can identify one stored row.

use crate::projection::{Field, Object, Relation, Shape, by_key, known_row, shape};
use diesel::connection::SimpleConnection;
use diesel::result::{Error as DieselError, UnexpectedNullError};
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision, Sqlite};
use diesel::{Connection, QueryableByName, RunQueryDsl, SqliteConnection, sql_query};

diesel::table! { notes (id) { id -> Integer, body -> Text, } }

#[test]
fn a_temporary_shadow_changes_the_source_of_an_unqualified_read() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let request = by_key(notes::body, 1);
    let key = known_row(&request).unwrap();
    assert!(key.shape(&mut conn) == Shape::Row);

    conn.batch_execute("CREATE TEMP VIEW notes AS SELECT 1 AS id, 'shadow' AS body")
        .unwrap();
    assert!(key.shape(&mut conn) == Shape::Opaque);
    conn.batch_execute("DROP VIEW temp.notes").unwrap();
    assert!(key.shape(&mut conn) == Shape::Row);
}

#[test]
fn only_a_simple_rowid_table_with_the_requested_key_and_column_qualifies() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        r#"CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT);
           CREATE TABLE ""(id INTEGER PRIMARY KEY, body TEXT);
           CREATE VIEW notes_view AS SELECT id, body FROM notes;
           CREATE TABLE key_storage(id INTEGER PRIMARY KEY, body TEXT) WITHOUT ROWID;
           CREATE TABLE derived(id INTEGER PRIMARY KEY, body TEXT, n INT AS (length(body)));
           CREATE TABLE shadows_rowid(id INTEGER PRIMARY KEY, body TEXT, _RoWiD_ INT);
           CREATE TABLE composite(id INTEGER, body TEXT, PRIMARY KEY(id, body));
           CREATE TABLE indexed(id INTEGER PRIMARY KEY, body TEXT);
           CREATE INDEX by_body ON indexed(body);"#,
    )
    .unwrap();
    assert!(shape(&mut conn, "notes", "ID", "BODY") == Shape::Row);
    for (table, key, projected) in [
        ("", "id", "body"),
        ("SQLITE_SCHEMA", "rowid", "name"),
        ("absent", "id", "body"),
        ("notes_view", "id", "body"),
        ("key_storage", "id", "body"),
        ("derived", "id", "body"),
        ("shadows_rowid", "id", "body"),
        ("composite", "id", "body"),
        ("notes", "id", "absent"),
        ("notes", "body", "id"),
        ("indexed", "id", "body"),
    ] {
        assert!(
            shape(&mut conn, table, key, projected) == Shape::Opaque,
            "{table:?}: key {key}, output {projected}"
        );
    }
}

#[test]
fn incomplete_or_denied_column_metadata_cannot_certify_a_row() {
    for decision in [AuthorizerDecision::Ignore, AuthorizerDecision::Deny] {
        let mut conn = SqliteConnection::establish(":memory:").unwrap();
        conn.batch_execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.on_authorize(move |action| match action {
            AuthorizerContext::Pragma(p) if p.name == Some("table_xinfo") => decision,
            _ => AuthorizerDecision::Allow,
        });
        assert!(shape(&mut conn, "notes", "id", "body") == Shape::Opaque);
    }
}

#[test]
fn a_null_metadata_field_is_a_decoder_error_not_a_schema_fact() {
    fn rejects_null<T: QueryableByName<Sqlite> + 'static>(conn: &mut SqliteConnection, sql: &str) {
        let Err(DieselError::DeserializationError(cause)) = sql_query(sql).get_result::<T>(conn)
        else {
            panic!("expected a schema decoding error: {sql}");
        };
        assert!(cause.is::<UnexpectedNullError>(), "{sql}: {cause}");
    }

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    // These rows exercise the decoder boundary, not SQLite's ordinary PRAGMA output.
    rejects_null::<Object>(&mut conn, "SELECT NULL AS name");
    for sql in [
        "SELECT NULL AS type, 2 AS ncol, 0 AS wr",
        "SELECT 'table' AS type, NULL AS ncol, 0 AS wr",
        "SELECT 'table' AS type, 2 AS ncol, NULL AS wr",
    ] {
        rejects_null::<Relation>(&mut conn, sql);
    }
    for sql in [
        "SELECT NULL AS name, 'INTEGER' AS type, 1 AS pk, 0 AS hidden",
        "SELECT 'id' AS name, NULL AS type, 1 AS pk, 0 AS hidden",
        "SELECT 'id' AS name, 'INTEGER' AS type, NULL AS pk, 0 AS hidden",
        "SELECT 'id' AS name, 'INTEGER' AS type, 1 AS pk, NULL AS hidden",
    ] {
        rejects_null::<Field>(&mut conn, sql);
    }
}
