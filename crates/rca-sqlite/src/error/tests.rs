//! Checks the error boundary against the linked driver, not its message text.

use std::{error::Error as _, io};

use diesel::{Connection, RunQueryDsl, SqliteConnection, connection::SimpleConnection};

use super::{Error, ErrorKind, Operation};

#[test]
fn real_constraints_keep_only_the_codes_diesel_identifies() {
    let mut db = SqliteConnection::establish(":memory:").unwrap();
    db.batch_execute(
        "CREATE TABLE choices(value INTEGER NOT NULL UNIQUE CHECK(value > 0));
         INSERT INTO choices VALUES (1)",
    )
    .unwrap();
    for (statement, expected) in [
        (
            "INSERT INTO choices VALUES (0)",
            Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK),
        ),
        (
            "INSERT INTO choices VALUES (NULL)",
            Some(libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL),
        ),
        ("INSERT INTO choices VALUES (1)", None),
    ] {
        let cause = diesel::sql_query(statement).execute(&mut db).unwrap_err();
        let error = Error::diesel(Operation::Write, cause);
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Write, ErrorKind::Constraint)
        );
        assert_eq!(error.sqlite_code(), expected);
        assert!(error.source().unwrap().is::<diesel::result::Error>());
    }
}

#[test]
fn only_clones_of_the_same_application_failure_compare_equal() {
    let rejected = || Error::application(io::Error::other("private rejection"));
    let first = rejected();
    assert_eq!(first, first.clone());
    assert_ne!(first, rejected());
    assert!(!first.same_failure(&first));
}
