//! Forces directory removal to fail after the database handles have closed.

use std::{error::Error as _, fs, io};

use diesel::{
    connection::SimpleConnection,
    result::Error as DieselError,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;

use super::Location;
use crate::{Database, ErrorKind, Operation};

#[test]
fn removal_failure_preserves_migration_rollback_and_a_successful_commit() {
    for (reject, deny_rollback) in [(true, false), (true, true), (false, false)] {
        let rescued = tempfile::tempdir().unwrap();
        let moved = rescued.path().join("database");
        let mut blocker = None;
        let error = Location::Temporary
            .with_file(|file| {
                let opened = block_on(
                    Database::builder(file)
                        .create_if_missing(true)
                        .configure_connections(move |conn| {
                            if deny_rollback {
                                conn.on_authorize(|action| match action {
                                    AuthorizerContext::Transaction(tx)
                                        if tx.operation == Some("ROLLBACK") =>
                                    {
                                        AuthorizerDecision::Deny
                                    }
                                    _ => AuthorizerDecision::Allow,
                                });
                            }
                            Ok::<_, DieselError>(())
                        })
                        .migrate(move |conn| {
                            conn.batch_execute("CREATE TABLE counts(n INTEGER CHECK(n > 0))")?;
                            if reject {
                                conn.batch_execute("INSERT INTO counts VALUES (-1)")?;
                            }
                            Ok::<_, DieselError>(())
                        })
                        .open(),
                );
                let result = opened.and_then(|db| block_on(db.close()));
                // Both handles are gone. Replace only this fixture's directory with
                // an ordinary, guarded file: remove_dir_all must fail even as root.
                let directory = file.parent().unwrap();
                fs::rename(directory, &moved).unwrap();
                fs::File::create_new(directory).unwrap();
                blocker = Some(tempfile::TempPath::try_from_path(directory).unwrap());
                result
            })
            .unwrap_err();
        let blocker = blocker.unwrap();
        let expected = fs::remove_dir_all(&blocker).unwrap_err().kind();
        if reject {
            assert_eq!(
                (error.operation(), error.kind()),
                (
                    Operation::Migrate,
                    if deny_rollback {
                        ErrorKind::Indeterminate
                    } else {
                        ErrorKind::Migration
                    }
                )
            );
            assert_eq!(
                error.sqlite_code(),
                Some(libsqlite3_sys::SQLITE_CONSTRAINT_CHECK)
            );
            assert!(error.source().unwrap().is::<DieselError>());
            assert_eq!(error.rollback_error().is_some(), deny_rollback);
            assert_eq!(error.cleanup_error().unwrap().kind(), expected);
        } else {
            assert_eq!(
                (error.operation(), error.kind()),
                (Operation::Close, ErrorKind::Cleanup)
            );
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .kind(),
                expected
            );
            assert!(error.cleanup_error().is_none());
        }
        let db = rusqlite::Connection::open(moved.join("fixture.sqlite")).unwrap();
        let tables: i32 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='counts'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, i32::from(!reject));
        blocker.close().unwrap();
    }
}
