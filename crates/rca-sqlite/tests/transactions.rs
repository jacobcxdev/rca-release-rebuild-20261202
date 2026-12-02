//! Exercises file ownership and transaction boundaries through the public API.

#[path = "transactions/diagnostics.rs"]
mod diagnostics;

#[path = "transactions/changes.rs"]
mod changes;

#[path = "transactions/conflicts.rs"]
mod conflicts;

use std::{io, path::Path, sync::Barrier, thread, time::Duration};

use diesel::{connection::SimpleConnection, prelude::*};
use futures_executor::block_on;
use rca_sqlite::{Database, ReadResult, WriteError};
use rusqlite::Connection;

diesel::table! {
    lists (id) {
        id -> Integer,
        title -> Text,
    }
}

diesel::table! {
    labels (id) {
        id -> Integer,
        list_id -> Integer,
        name -> Text,
    }
}

diesel::joinable!(labels -> lists (list_id));
diesel::allow_tables_to_appear_in_same_query!(lists, labels);

/// Reads the list and its labels in one ordered projection.
fn list_labels(conn: &mut SqliteConnection) -> ReadResult<Vec<(String, String)>> {
    Ok(lists::table
        .inner_join(labels::table)
        .select((lists::title, labels::name))
        .order_by(labels::id)
        .load(conn)?)
}

#[test]
fn missing_file_requires_explicit_creation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lists.sqlite");
    block_on(Database::open(&path)).expect_err("opening must not create a file");
    assert!(!path.try_exists().unwrap());

    let db = block_on(Database::builder(&path).create_if_missing(true).open()).unwrap();
    block_on(db.close()).unwrap();
    let reopened = block_on(Database::open(&path)).unwrap();
    block_on(reopened.close()).unwrap();
}

#[test]
fn caught_implicit_rollback_cannot_commit_a_later_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lists.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
             INSERT INTO lists VALUES (1, 'Original');",
        )
        .unwrap();
    let db = block_on(Database::open(&path)).unwrap();

    let (report, observed) = std::sync::mpsc::channel();
    let result = block_on(db.write(move |conn| {
        conn.batch_execute("INSERT INTO lists VALUES (2, 'Before error')")?;
        let conflict = conn.batch_execute("INSERT OR ROLLBACK INTO lists VALUES (1, 'Duplicate')");
        let later = diesel::insert_into(lists::table)
            .values((lists::id.eq(3), lists::title.eq("After error")))
            .execute(conn);
        report.send((conflict, later.is_err())).unwrap();
        later
    }));

    let (conflict, later_refused) = observed.recv().unwrap();
    assert!(matches!(
        conflict,
        Err(diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::UniqueViolation,
            _
        ))
    ));
    assert!(later_refused);
    result.expect_err("a lost transaction cannot report a successful write");
    let rows: Vec<(i64, String)> = oracle
        .prepare("SELECT id, title FROM lists ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows, [(1, "Original".to_owned())]);
}

#[test]
fn acknowledged_commit_survives_a_typed_rejection_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lists.sqlite");
    let db = block_on(
        Database::builder(&path)
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
                     CREATE TABLE labels(id INTEGER PRIMARY KEY, list_id INTEGER NOT NULL
                         REFERENCES lists(id), name TEXT NOT NULL);",
                )
            })
            .open(),
    )
    .unwrap();
    let oracle = Connection::open(&path).unwrap();
    let affected = block_on(db.write(|conn| {
        diesel::insert_into(lists::table)
            .values((lists::id.eq(7), lists::title.eq("Garden")))
            .execute(conn)?;
        diesel::insert_into(labels::table)
            .values((
                labels::id.eq(23),
                labels::list_id.eq(7),
                labels::name.eq("Sow"),
            ))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(affected, 1);
    let expected = vec![("Garden".to_owned(), "Sow".to_owned())];
    assert_eq!(block_on(db.read_with(list_labels)).unwrap(), expected);
    let committed = ("Garden".to_owned(), vec![(23, 7, "Sow".to_owned())]);
    assert_eq!(stored_rows(&oracle), committed);

    let rejection = block_on(db.write(|conn| {
        conn.batch_execute(
            "UPDATE lists SET title = 'Draft' WHERE id = 7;
             DELETE FROM labels WHERE list_id = 7;
             INSERT INTO labels VALUES (42, 7, 'Weed');",
        )
        .map_err(io::Error::other)?;
        Err::<(), _>(io::Error::from(io::ErrorKind::PermissionDenied))
    }))
    .unwrap_err();
    let WriteError::Rejected(reason) = rejection else {
        panic!("expected confirmed rollback, got {rejection:?}");
    };
    assert_eq!(reason.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(stored_rows(&oracle), committed);
    drop(oracle);

    block_on(db.close()).unwrap();
    let reopened = block_on(Database::open(&path)).unwrap();
    assert_eq!(block_on(reopened.read_with(list_labels)).unwrap(), expected);
    block_on(reopened.close()).unwrap();
}

/// Checks each table separately: a join alone would hide an orphaned label.
fn stored_rows(oracle: &Connection) -> (String, Vec<(i32, i32, String)>) {
    let title = oracle
        .query_row("SELECT title FROM lists WHERE id = 7", [], |row| row.get(0))
        .unwrap();
    let labels = oracle
        .prepare("SELECT id, list_id, name FROM labels ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (title, labels)
}

#[test]
fn concurrent_migrations_own_the_write_lock_before_inspecting_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("installed.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE installed(version INTEGER NOT NULL);
             INSERT INTO installed VALUES (0);",
        )
        .unwrap();

    let start = Barrier::new(2);
    thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let probe_path = path.clone();
                start.wait();
                let db = block_on(
                    Database::builder(&path)
                        .migrate(move |conn| {
                            assert_other_writer_is_busy(&probe_path);
                            conn.batch_execute(
                                "CREATE TABLE IF NOT EXISTS applied(step INTEGER NOT NULL);
                                 INSERT INTO applied SELECT 1 FROM installed WHERE version = 0;
                                 UPDATE installed SET version = 1 WHERE version = 0;",
                            )
                        })
                        .open(),
                )
                .unwrap();
                block_on(db.close()).unwrap();
            });
        }
    });

    let state: (i32, i32) = oracle
        .query_row(
            "SELECT version, (SELECT count(*) FROM applied) FROM installed",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, (1, 1));
}

#[test]
fn failed_upgrade_rolls_back_data_and_schema_before_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("installed.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE cards(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
             INSERT INTO cards VALUES (9, 'Retained'); PRAGMA user_version = 1;",
        )
        .unwrap();

    let upgrade = "ALTER TABLE cards ADD COLUMN colour TEXT;
                   UPDATE cards SET colour = 'green'; PRAGMA user_version = 2;";
    block_on(
        Database::builder(&path)
            .migrate(move |conn| {
                conn.batch_execute(upgrade)?;
                conn.batch_execute("INSERT INTO cards(id, title) VALUES (9, 'Duplicate')")
            })
            .open(),
    )
    .expect_err("the last statement violates the installed primary key");
    let before_retry: (i32, String, i32) = oracle
        .query_row(
            "SELECT user_version, title,
                    (SELECT count(*) FROM pragma_table_info('cards') WHERE name = 'colour')
             FROM cards, pragma_user_version WHERE id = 9",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(before_retry, (1, "Retained".to_owned(), 0));

    let db = block_on(
        Database::builder(&path)
            .migrate(move |conn| conn.batch_execute(upgrade))
            .open(),
    )
    .unwrap();
    block_on(db.close()).unwrap();
    let after_retry: (i32, String, String) = oracle
        .query_row(
            "SELECT user_version, title, colour FROM cards, pragma_user_version WHERE id = 9",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(after_retry, (2, "Retained".to_owned(), "green".to_owned()));
}

/// Competes on a separate connection before the migration has run any SQL.
fn assert_other_writer_is_busy(path: &Path) {
    let contender = Connection::open(path).unwrap();
    contender.busy_timeout(Duration::ZERO).unwrap();
    let blocked = contender.execute_batch("BEGIN IMMEDIATE").unwrap_err();
    assert_eq!(
        blocked.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy)
    );
}
