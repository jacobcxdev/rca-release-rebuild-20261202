//! Checks how application values and failed writes survive binding and reopening.

mod bindings;
mod calendar;
mod date_storage;
mod tagged_affinity;
mod uuid_storage;

use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Binary, Integer, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadResult, WriteError};
use rusqlite::Connection;

use crate::{Checked, Native, Reading};

fn checked(db: &Database, id: i32) -> ReadResult<Option<Reading>> {
    block_on(db.read_with(move |conn| {
        Ok(diesel::sql_query("SELECT value FROM samples WHERE id = ?")
            .bind::<Integer, _>(id)
            .get_result::<Reading>(conn)
            .optional()?)
    }))
}

#[test]
fn checked_decoding_distinguishes_no_row_null_storage_class_and_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("samples.sqlite");
    let oracle = Connection::open(&path).unwrap();
    // No column affinity: numeric text must reach both decoders as TEXT.
    oracle
        .execute_batch(
            "CREATE TABLE samples(id INTEGER PRIMARY KEY, value);
         INSERT INTO samples VALUES (1,NULL),(2,17),(3,'17'),(4,'bad'),(5,2147483648),(6,X'');",
        )
        .unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    assert_eq!(checked(&db, 0).unwrap(), None);
    assert_eq!(checked(&db, 1).unwrap(), Some(Reading { value: None }));
    assert_eq!(
        checked(&db, 2).unwrap(),
        Some(Reading {
            value: Some(Checked(17))
        })
    );
    for id in [3, 4, 5, 6] {
        assert_eq!(checked(&db, id).unwrap_err().kind(), ErrorKind::Query);
    }

    let native = block_on(db.read_with(|conn| {
        Ok(
            diesel::sql_query("SELECT value FROM samples WHERE id IN (3,4) ORDER BY id")
                .load::<Native>(conn)?
                .into_iter()
                .map(|row| row.value)
                .collect::<Vec<_>>(),
        )
    }))
    .unwrap();
    assert_eq!(native, [17, 0]);
    block_on(db.close()).unwrap();
}

#[derive(QueryableByName)]
struct Fields {
    #[diesel(sql_type = Nullable<Text>)]
    label: Option<String>,
    #[diesel(sql_type = Binary)]
    payload: Vec<u8>,
}

#[test]
fn omitted_null_empty_and_embedded_nul_fields_survive_binding_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fields.sqlite");
    let db = block_on(Database::builder(&path).create_if_missing(true).migrate(|conn| {
        conn.batch_execute("CREATE TABLE entries(id INTEGER PRIMARY KEY, label TEXT DEFAULT 'new', payload BLOB NOT NULL)")
    }).open()).unwrap();
    block_on(db.write(|conn| {
        diesel::sql_query("INSERT INTO entries(payload) VALUES (?)")
            .bind::<Binary, _>(&[] as &[u8])
            .execute(conn)?;
        let sql = "INSERT INTO entries(label,payload) VALUES (?,?)";
        for (label, payload) in [
            (None, &[][..]),
            (Some(""), &[0][..]),
            (Some("a\0b"), &[0, 255, 0][..]),
        ] {
            diesel::sql_query(sql)
                .bind::<Nullable<Text>, _>(label)
                .bind::<Binary, _>(payload)
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();
    block_on(db.close()).unwrap();

    let expected = vec![
        (Some("new".to_owned()), vec![]),
        (None, vec![]),
        (Some(String::new()), vec![0]),
        (Some("a\0b".to_owned()), vec![0, 255, 0]),
    ];
    let oracle = Connection::open(&path).unwrap();
    let actual = oracle
        .prepare("SELECT label,payload FROM entries ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(actual, expected);
    let db = block_on(Database::open(&path)).unwrap();
    let rows = block_on(db.read_with(|conn| {
        Ok(
            diesel::sql_query("SELECT label,payload FROM entries ORDER BY id")
                .load::<Fields>(conn)?
                .into_iter()
                .map(|row| (row.label, row.payload))
                .collect::<Vec<_>>(),
        )
    }))
    .unwrap();
    assert_eq!(rows, expected);
    block_on(db.close()).unwrap();
}

#[test]
fn bounded_full_database_never_commits_the_earlier_statement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE chunks(bytes BLOB); INSERT INTO chunks VALUES (X'01')")
        .unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    let failure = block_on(db.write(|conn| {
        // SQLite cannot reduce the cap below the pages already allocated.
        conn.batch_execute("PRAGMA main.max_page_count=1; INSERT INTO chunks VALUES (X'02')")
            .unwrap();
        conn.batch_execute("INSERT INTO chunks VALUES (zeroblob(1048576))")
    }))
    .unwrap_err();
    // FULL can roll back the transaction itself. If a second rollback fails,
    // retain the cause without promising that the transaction manager confirmed it.
    let cause = match failure {
        WriteError::Rejected(error)
        | WriteError::Indeterminate {
            reason: Some(error),
            ..
        } => error,
        other => panic!("expected the failing statement's error, got {other:?}"),
    };
    let diesel::result::Error::DatabaseError(_, details) = cause else {
        panic!("expected a SQLite error");
    };
    assert_eq!(details.message(), "database or disk is full");
    let stored: String = oracle
        .query_row(
            "SELECT group_concat(hex(bytes), ',') FROM chunks",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, "01");
    // An unconfirmed second rollback retires the owner instead of reusing it.
    if let Err(error) = block_on(db.close()) {
        assert!(matches!(
            error.kind(),
            ErrorKind::WorkerLost | ErrorKind::Indeterminate
        ));
    }
}
