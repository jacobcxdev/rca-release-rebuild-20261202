//! Separates a committed migration from later failures installing connection-local objects.

use std::{error::Error as _, fs, path::Path, pin::pin, sync::mpsc, time::Duration};

use diesel::{
    connection::SimpleConnection, dsl::sql, prelude::*, result::Error as DieselError,
    sql_types::Integer,
};
use diesel_migrations::FileBasedMigrations;
use futures_executor::block_on;
use futures_util::FutureExt;
use rca_sqlite::{Database, Error, ErrorKind, Operation};
use rusqlite::Connection;

const WRITER: &str = "CREATE TEMP TABLE boot AS SELECT amount + 1 AS value FROM main.balances";
const READER: &str =
    "CREATE TEMP TABLE boot AS SELECT amount + 2 AS value, query_only AS at_install
     FROM main.balances, pragma_query_only";

fn open(path: &Path, steps: &Path, writer: &str, reader: &str) -> Result<Database, Error> {
    block_on(
        Database::builder(path)
            .create_if_missing(true)
            .migrations(FileBasedMigrations::from_path(steps).unwrap())
            .writer_temp_schema(writer)
            .reader_temp_schema(reader)
            .open(),
    )
}

fn assert_sql_cause(error: &Error, text: &str) {
    let Some(DieselError::DatabaseError(_, cause)) =
        error.source().and_then(|cause| cause.downcast_ref())
    else {
        panic!("expected the original SQLite statement error: {error:?}");
    };
    assert!(cause.message().contains(text), "{}", cause.message());
}

fn installed(oracle: &Connection) -> (String, i32) {
    oracle
        .query_row(
            "SELECT version, amount FROM main.__diesel_schema_migrations, main.balances",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

#[test]
fn failed_role_setup_returns_no_owner_without_undoing_the_migration() {
    let migrations = tempfile::tempdir().unwrap();
    let step = migrations.path().join("001_balances");
    fs::create_dir(&step).unwrap();
    // Not idempotent: a retry which reapplies this migration will fail.
    fs::write(
        step.join("up.sql"),
        "CREATE TABLE balances(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL);
         INSERT INTO balances VALUES (1, 40);",
    )
    .unwrap();

    for (writer, reader, cause) in [
        (
            "CREATE TEMP TABLE boot(value); INSERT INTO temp.boot SELECT n FROM missing_source;",
            READER,
            "missing_source",
        ),
        (
            WRITER,
            // This must fail on the main file's access mode, not its SQL guard.
            "PRAGMA query_only=OFF; UPDATE main.balances SET amount=999 WHERE id=1;",
            "readonly",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("accounts.sqlite");
        let error = open(&path, migrations.path(), writer, reader).unwrap_err();
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Configure, ErrorKind::Configuration)
        );
        assert_sql_cause(&error, cause);
        let oracle = Connection::open(&path).unwrap();
        assert_eq!(installed(&oracle), ("001".to_owned(), 40));

        let db = open(&path, migrations.path(), WRITER, READER).unwrap();
        let writer_value =
            block_on(db.write(|conn| {
                sql::<Integer>("SELECT value FROM temp.boot").get_result::<i32>(conn)
            }))
            .unwrap();
        assert_eq!(writer_value, 41);
        let reader_value = block_on(db.read_with(|conn| {
            Ok(sql::<Integer>(
                "SELECT value FROM temp.boot WHERE at_install=0 AND (SELECT query_only FROM pragma_query_only)=1",
            )
            .get_result::<i32>(conn)?)
        }))
        .unwrap();
        assert_eq!(reader_value, 42);
        let blocked =
            block_on(db.read_with(|conn| {
                Ok(conn.batch_execute("INSERT INTO temp.boot(value) VALUES (99)")?)
            }))
            .unwrap_err();
        assert_eq!(blocked.operation(), Operation::Read);
        assert_sql_cause(&blocked, "readonly");

        // An unqualified lookup on another connection must not resolve either TEMP table.
        assert!(
            oracle
                .prepare("SELECT value FROM boot")
                .unwrap_err()
                .to_string()
                .contains("no such table")
        );
        block_on(db.close()).unwrap();
        assert_eq!(installed(&oracle), ("001".to_owned(), 40));
    }
}

#[test]
fn open_stays_pending_until_the_reader_has_its_own_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("opening.sqlite");
    let (entered, at_reader) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let limit = Duration::from_secs(10);
    let builder = Database::builder(&path)
        .create_if_missing(true)
        .configure_connections(move |conn| {
            if sql::<Integer>("PRAGMA query_only").get_result::<i32>(conn)? == 1 {
                entered.send(()).unwrap();
                parked
                    .recv_timeout(limit)
                    .expect("reader setup was not released");
            }
            Ok::<_, DieselError>(())
        })
        .migrate(|conn| {
            conn.batch_execute("CREATE TABLE balances(amount); INSERT INTO balances VALUES(40)")
        })
        .writer_temp_schema(WRITER)
        .reader_temp_schema(READER);
    let mut opening = pin!(builder.open());
    assert!(opening.as_mut().now_or_never().is_none());
    at_reader
        .recv_timeout(limit)
        .expect("reader never reached setup");
    assert!(opening.as_mut().now_or_never().is_none());
    // Migration is visible to another connection, but this owner is not ready.
    let observed: i32 = Connection::open(&path)
        .unwrap()
        .query_row("SELECT amount FROM balances", [], |row| row.get(0))
        .unwrap();
    assert_eq!(observed, 40);
    resume.send(()).unwrap();
    let db = block_on(opening).unwrap();
    let value = block_on(db.read_with(|conn| {
        Ok(sql::<Integer>("SELECT value FROM temp.boot").get_result::<i32>(conn)?)
    }))
    .unwrap();
    assert_eq!(value, 42);
    block_on(db.close()).unwrap();
}
