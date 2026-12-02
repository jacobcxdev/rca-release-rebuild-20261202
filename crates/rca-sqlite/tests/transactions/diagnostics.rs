//! Checks which parts of database failures an application can safely log.

use std::{error::Error as _, fmt, io};

use diesel::prelude::*;
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Operation, WriteError};

use super::lists;

/// Exercise display, standard debug, and the verbose debug form used by test failures.
fn assert_redacted(error: &(impl fmt::Debug + fmt::Display), private: &str) {
    for message in [
        format!("{error}"),
        format!("{error:?}"),
        format!("{error:#?}"),
    ] {
        assert!(
            !message.contains(private),
            "default formatting leaked application data"
        );
    }
}

#[test]
fn public_diagnostics_hide_the_caller_data_but_keep_the_cause_inspectable() {
    const PRIVATE: &str = "private-list-name";
    let dir = tempfile::tempdir().unwrap();
    let builder = Database::builder(dir.path().join(PRIVATE)).create_if_missing(true);
    assert!(!format!("{builder:?}").contains(PRIVATE));
    let db = block_on(builder.open()).unwrap();
    assert!(!format!("{db:?}").contains(PRIVATE));

    let rejection = block_on(db.write(|_| Err::<(), _>(io::Error::other(PRIVATE)))).unwrap_err();
    assert_redacted(&rejection, PRIVATE);
    assert_eq!(rejection.source().unwrap().to_string(), PRIVATE);
    assert!(matches!(rejection, WriteError::Rejected(_)));

    let invalid = block_on(db.read_with(|_| {
        Err::<(), _>(rca_sqlite::ReadError::application(io::Error::other(
            PRIVATE,
        )))
    }))
    .unwrap_err();
    assert_redacted(&invalid, PRIVATE);
    assert_eq!(invalid.kind(), ErrorKind::Application);
    assert_eq!(invalid.source().unwrap().to_string(), PRIVATE);
    assert!(invalid.rollback_error().is_none());

    block_on(db.close()).unwrap();
    let refused = block_on(db.write(|_| Ok::<_, io::Error>(()))).unwrap_err();
    assert_redacted(&refused, PRIVATE);
    let cause = refused
        .source()
        .unwrap()
        .downcast_ref::<rca_sqlite::Error>()
        .unwrap();
    assert_eq!(
        (cause.operation(), cause.kind()),
        (Operation::Write, ErrorKind::Closed)
    );
    assert!(cause.source().is_none());
}

#[test]
fn a_required_row_and_an_optional_row_report_absence_differently() {
    use diesel::connection::SimpleConnection as _;
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("empty.sqlite"))
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
                )
            })
            .open(),
    )
    .unwrap();
    let missing =
        block_on(db.read_with(|conn| Ok(lists::table.select(lists::title).first::<String>(conn)?)))
            .unwrap_err();
    assert_eq!(
        (missing.operation(), missing.kind()),
        (Operation::Read, ErrorKind::NotFound)
    );
    assert!(missing.sqlite_code().is_none());
    let optional = block_on(db.read_with(|conn| {
        Ok(lists::table
            .select(lists::title)
            .first::<String>(conn)
            .optional()?)
    }))
    .unwrap();
    assert_eq!(optional, None);
    block_on(db.close()).unwrap();
}
