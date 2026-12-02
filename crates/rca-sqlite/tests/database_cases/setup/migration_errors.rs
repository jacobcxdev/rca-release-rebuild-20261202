//! Checks what a caller can learn when its migration fails inside a transaction.

use std::{error::Error as _, io, path::Path};

use diesel::{
    RunQueryDsl,
    result::Error as DieselError,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;
use rca_sqlite::{Database, Error, ErrorKind, Operation};
use rusqlite::Connection;

const CHECK: &str = "INSERT INTO counts VALUES (0)";

fn installed(path: &Path) -> Connection {
    let oracle = Connection::open(path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE counts(n INTEGER NOT NULL UNIQUE CHECK(n > 0));
         INSERT INTO counts VALUES (1);",
        )
        .unwrap();
    oracle
}

#[test]
fn migration_rejection_preserves_only_the_codes_diesel_distinguishes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.sqlite");
    let oracle = installed(&path);
    for (statement, code, deny_rollback) in [
        (CHECK, Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK), false),
        (
            "INSERT INTO counts VALUES (NULL)",
            Some(libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL),
            false,
        ),
        ("INSERT INTO counts VALUES (1)", None, false),
        (CHECK, Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK), true),
    ] {
        let mut builder = Database::builder(&path);
        if deny_rollback {
            builder = builder.configure_connections(|conn| {
                conn.on_authorize(|action| match action {
                    AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
                        AuthorizerDecision::Deny
                    }
                    _ => AuthorizerDecision::Allow,
                });
                Ok::<(), DieselError>(())
            });
        }
        let error = block_on(
            builder
                .migrate(move |conn| {
                    diesel::sql_query("INSERT INTO counts VALUES (2)").execute(conn)?;
                    diesel::sql_query(statement).execute(conn)?;
                    Ok::<(), DieselError>(())
                })
                .open(),
        )
        .unwrap_err();
        assert_eq!(error.operation(), Operation::Migrate);
        assert_eq!(
            error.kind(),
            if deny_rollback {
                ErrorKind::Indeterminate
            } else {
                ErrorKind::Migration
            }
        );
        assert_eq!(error.sqlite_code(), code);
        assert!(error.source().unwrap().is::<DieselError>());
        assert_eq!(error.rollback_error().is_some(), deny_rollback);
        let rows: Vec<i32> = oracle
            .prepare("SELECT n FROM counts ORDER BY n")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows, [1]);
    }
}

#[test]
fn migration_sources_retain_the_original_concrete_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.sqlite");
    drop(installed(&path));
    // A request helper can return the database crate's own typed error.
    let typed = block_on(
        Database::builder(&path)
            .migrate(|conn| {
                diesel::sql_query(CHECK)
                    .execute(conn)
                    .map(|_| ())
                    .map_err(Error::from)
            })
            .open(),
    )
    .unwrap_err();
    assert_eq!(
        typed.sqlite_code(),
        Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK)
    );
    assert!(typed.source().unwrap().is::<Error>());

    // A custom callback wrapper stays the primary cause. Its message or nested
    // errors do not authorise attributing a particular code to that wrapper.
    let custom = block_on(
        Database::builder(&path)
            .migrate(|conn| {
                diesel::sql_query(CHECK)
                    .execute(conn)
                    .map(|_| ())
                    .map_err(io::Error::other)
            })
            .open(),
    )
    .unwrap_err();
    assert_eq!(
        (custom.operation(), custom.kind()),
        (Operation::Migrate, ErrorKind::Migration)
    );
    assert!(custom.sqlite_code().is_none());
    assert!(
        custom
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .get_ref()
            .unwrap()
            .is::<DieselError>()
    );
}
