//! Checks the native snapshot acquisition and compound rollback failures.

use std::{
    cell::Cell,
    error::Error as _,
    hash::{Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use diesel::{
    Connection, RunQueryDsl,
    connection::SimpleConnection,
    sql_types::Integer,
    sqlite::{AuthorizerContext, AuthorizerDecision, SqliteConnection},
};

use super::{observe, read};

/// Exercises one immediate write on a connection configured by the test.
fn write<T, E>(
    conn: &mut SqliteConnection,
    apply: impl FnOnce(&mut SqliteConnection) -> Result<T, E>,
) -> Result<T, WriteError<E>> {
    super::immediate(conn, Operation::Write, apply)
}
use crate::{
    Database, Error, ErrorKind, Operation, QueryState, ReadResult, Request, WriteError,
    registry::Registry,
};

#[derive(diesel::QueryableByName)]
struct Answer {
    #[diesel(sql_type = Integer)]
    value: i32,
}

#[test]
fn denied_snapshot_is_not_contention_and_never_fetches_user_rows() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.on_authorize(|ctx| match ctx {
        AuthorizerContext::Select(_) => AuthorizerDecision::Deny,
        _ => AuthorizerDecision::Allow,
    });
    let error = observe::<()>(&mut conn, |_| {
        panic!("snapshot must be pinned before fetch")
    })
    .expect("transaction rolled back")
    .unwrap_err();
    assert_eq!(
        (error.kind(), error.sqlite_code()),
        (ErrorKind::Query, Some(libsqlite3_sys::SQLITE_AUTH))
    );
    assert!(!error.is_retryable());
    conn.remove_authorizer();
    assert_eq!(observe(&mut conn, |_| Ok(42)).unwrap().unwrap(), 42);
}

#[test]
fn refused_read_boundaries_distinguish_an_ordinary_sql_error_from_a_broken_owner() {
    for (deny_begin, deny_commit, deny_rollback, reject) in [
        (true, false, false, false),
        (false, true, false, false),
        (false, true, true, false),
        (false, false, true, true),
    ] {
        let mut conn = SqliteConnection::establish(":memory:").unwrap();
        conn.on_authorize(move |ctx| match ctx {
            AuthorizerContext::Transaction(tx)
                if match tx.operation {
                    Some("BEGIN") => deny_begin,
                    Some("COMMIT") => deny_commit,
                    Some("ROLLBACK") => deny_rollback,
                    _ => false,
                } =>
            {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        let called = Cell::new(false);
        let attempt = read(&mut conn, |conn| {
            called.set(true);
            conn.batch_execute("SELECT 1")?;
            if reject {
                Err(Error::application(std::io::Error::other(
                    "invalid projection",
                )))
            } else {
                Ok(42)
            }
        });
        assert_eq!(called.get(), !deny_begin);
        if deny_rollback {
            let loss = attempt.expect_err("a failed rollback retires this reader");
            assert_eq!(loss.kind(), ErrorKind::WorkerLost);
            assert!(loss.rollback_error().unwrap().is::<diesel::result::Error>());
            if reject {
                assert_eq!(
                    loss.source()
                        .unwrap()
                        .downcast_ref::<Error>()
                        .unwrap()
                        .kind(),
                    ErrorKind::Application
                );
            } else {
                assert!(loss.source().unwrap().is::<diesel::result::Error>());
            }
        } else {
            assert_eq!(attempt.unwrap().unwrap_err().kind(), ErrorKind::Query);
            conn.remove_authorizer();
            assert_eq!(read(&mut conn, |_| Ok(42)).unwrap().unwrap(), 42);
        }
    }
}

#[test]
fn an_existing_transaction_cannot_be_borrowed_as_an_independent_snapshot() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.begin_test_transaction().unwrap();
    let failure = read::<()>(&mut conn, |_| {
        panic!("must not read uncommitted caller data")
    })
    .unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::WorkerLost);
    assert!(matches!(
        failure
            .source()
            .unwrap()
            .downcast_ref::<diesel::result::Error>(),
        Some(diesel::result::Error::AlreadyInTransaction)
    ));
}

#[test]
fn a_conflict_that_ended_the_transaction_cannot_produce_a_commit_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("conflict.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute("CREATE TABLE events(id INTEGER PRIMARY KEY); INSERT INTO events VALUES(1)")
        .unwrap();
    let result = write(&mut conn, |conn| {
        conn.batch_execute("INSERT INTO events VALUES(2)")?;
        // Unlike ordinary constraint failure, ON CONFLICT ROLLBACK ends the
        // outer transaction. Handling the statement error cannot restore it.
        conn.batch_execute("INSERT OR ROLLBACK INTO events VALUES(1)")
            .unwrap_err();
        Ok::<_, diesel::result::Error>(())
    });
    let Err(WriteError::Indeterminate {
        reason: None,
        error,
    }) = result
    else {
        panic!("the ended transaction cannot acknowledge a commit");
    };
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Write, ErrorKind::Indeterminate)
    );
    let oracle = rusqlite::Connection::open(&path).unwrap();
    let ids: Vec<i32> = oracle
        .prepare("SELECT id FROM events ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(ids, [1]);
}

#[derive(PartialEq, Eq, Hash)]
struct Current;

impl Request for Current {
    type Output = i32;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<i32> {
        Ok(diesel::sql_query("SELECT value FROM answers")
            .get_result::<Answer>(conn)?
            .value)
    }
}

#[test]
fn live_registry_retries_a_locked_snapshot_without_another_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lock-control.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    // A rollback journal lets a second connection take an exclusive lock
    // after registration. An ordinary WAL writer would not block this reader.
    oracle
        .execute_batch(
            "PRAGMA journal_mode = DELETE;
         CREATE TABLE answers(value INTEGER); INSERT INTO answers VALUES (42)",
        )
        .unwrap();
    let mut reader = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    reader.set_busy_timeout(Duration::ZERO);
    let initial_version = crate::connection::data_version(&mut reader).unwrap();
    // The real owner keeps the registry's lease alive. The test itself drives
    // this one registry on its persistent, lockable reader connection.
    let owner = futures_executor::block_on(
        Database::builder(dir.path().join("lease.sqlite"))
            .create_if_missing(true)
            .open(),
    )
    .unwrap();
    let mut registry = Registry::default();
    let start = Instant::now();
    let (cursor, interest) = registry
        .register(&mut reader, Current, Some(i32::eq), owner.workers.clone())
        .unwrap();
    assert!(matches!(cursor.snapshot(), QueryState::Ready(row) if *row == 42));
    oracle.execute_batch("BEGIN EXCLUSIVE").unwrap();
    registry.refresh(&mut reader, interest.id).unwrap();
    assert!(
        matches!(cursor.snapshot(), QueryState::Failed(error, Some(row))
        if error.sqlite_code() == Some(libsqlite3_sys::SQLITE_BUSY) && *row == 42)
    );
    oracle.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        crate::connection::data_version(&mut reader).unwrap(),
        initial_version
    );

    // Drive only requested wakes. On a delayed host the monitor may already
    // be due first. Polling alone sees the unchanged version and cannot heal it.
    let mut next = registry.maintain(&mut reader, start).unwrap().unwrap();
    for _ in 0..2 {
        next = registry.maintain(&mut reader, next).unwrap().unwrap();
        if matches!(cursor.snapshot(), QueryState::Ready(_)) {
            break;
        }
    }
    assert!(matches!(cursor.snapshot(), QueryState::Ready(row) if *row == 42));
    drop(interest);
    futures_executor::block_on(owner.close()).unwrap();
}

fn native_wal_contention() -> Error {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exclusive.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "PRAGMA locking_mode = EXCLUSIVE;
         PRAGMA journal_mode = WAL;
         CREATE TABLE answers(value INTEGER);
         INSERT INTO answers VALUES (42)",
        )
        .unwrap();
    let mut reader = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    reader.set_busy_timeout(Duration::ZERO);
    let called = Cell::new(false);
    let error = observe(&mut reader, |_| {
        called.set(true);
        Ok(())
    })
    .expect("read connection remains usable")
    .unwrap_err();
    assert!(!called.get(), "a failed snapshot cannot run the callback");
    assert_eq!(error.kind(), ErrorKind::Contention);
    assert_eq!(error.sqlite_code(), Some(libsqlite3_sys::SQLITE_BUSY));
    assert!(error.is_retryable());

    // Release the file lock without making another data change.
    drop(oracle);
    let answer = observe(&mut reader, |conn| {
        Ok(diesel::sql_query("SELECT value FROM answers")
            .get_result::<Answer>(conn)?
            .value)
    })
    .expect("read connection remains usable")
    .unwrap();
    assert_eq!(answer, 42);
    error
}

#[test]
fn pinned_snapshot_reports_native_busy_and_recovers_without_a_write() {
    assert_eq!(native_wal_contention().operation(), Operation::Read);
}

/// Replays a separately captured native error; the managed WAL file is not locked.
struct ReplayContention {
    error: Error,
    blocked: Arc<AtomicBool>,
}

impl PartialEq for ReplayContention {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.blocked, &other.blocked)
    }
}

impl Eq for ReplayContention {}

impl Hash for ReplayContention {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.blocked).hash(state);
    }
}

impl Request for ReplayContention {
    type Output = i32;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<i32> {
        let answer = Current.fetch(conn)?;
        if answer == 43 && self.blocked.load(Ordering::Acquire) {
            return Err(self.error.clone());
        }
        Ok(answer)
    }
}

#[test]
fn live_lease_retries_replayed_native_busy_after_the_final_commit() {
    use futures_executor::block_on;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE answers(value INTEGER); INSERT INTO answers VALUES (42)")
        .unwrap();
    let owner = block_on(Database::builder(&path).open()).unwrap();
    let blocked = Arc::new(AtomicBool::new(true));
    let request = ReplayContention {
        error: native_wal_contention(),
        blocked: Arc::clone(&blocked),
    };
    let mut lease = block_on(owner.observe(request)).unwrap();
    assert!(matches!(block_on(lease.next()), Some(QueryState::Ready(value)) if *value == 42));

    // One external commit gives one change in data_version, with no managed wake.
    assert_eq!(
        oracle.execute("UPDATE answers SET value=43", []).unwrap(),
        1
    );
    let (send, states) = mpsc::channel();
    let observer = thread::spawn(move || {
        for _ in 0..2 {
            send.send(block_on(lease.next())).unwrap();
        }
    });
    let limit = Duration::from_secs(10);
    let failure = states.recv_timeout(limit);
    // The test can release this gate without waking the worker or changing SQLite.
    blocked.store(false, Ordering::Release);
    let recovery = states.recv_timeout(limit);
    // Closing before asserting also releases the observer if a retry was lost.
    block_on(owner.close()).unwrap();
    observer.join().unwrap();
    assert!(
        matches!(failure.unwrap(), Some(QueryState::Failed(error, Some(last)))
            if error.kind() == ErrorKind::Contention
                && error.sqlite_code() == Some(libsqlite3_sys::SQLITE_BUSY) && *last == 42)
    );
    assert!(matches!(recovery.unwrap(), Some(QueryState::Ready(value)) if *value == 43));
}

#[test]
fn an_earlier_error_does_not_acquire_a_later_statements_code() {
    let mut reader = SqliteConnection::establish(":memory:").unwrap();
    reader
        .batch_execute("CREATE TABLE t(v); PRAGMA query_only = ON")
        .unwrap();
    let error = observe(&mut reader, |conn| {
        // The returned error is neither the most recent failure nor the most
        // recent statement. Sampling the connection afterwards cannot identify it.
        let first = conn
            .batch_execute("SELECT * FROM private_table")
            .unwrap_err();
        conn.batch_execute("INSERT INTO t VALUES (1)").unwrap_err();
        conn.batch_execute("SELECT 1").unwrap();
        Err::<(), _>(first.into())
    })
    .expect("read connection remains usable")
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Query);
    assert_eq!(error.sqlite_code(), None);
    assert!(!error.is_retryable());
    assert!(
        error
            .source()
            .unwrap()
            .to_string()
            .contains("private_table")
    );
    assert!(!format!("{error:?}: {error}").contains("private_table"));
}

#[test]
fn a_rejected_callback_and_failed_rollback_preserve_both_causes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rollback.sqlite");
    let mut writer = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    writer
        .batch_execute("CREATE TABLE items(id INTEGER)")
        .unwrap();
    writer.on_authorize(|context| match context {
        AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
            AuthorizerDecision::Deny
        }
        _ => AuthorizerDecision::Allow,
    });
    let result = write(&mut writer, |conn| {
        conn.batch_execute("INSERT INTO items VALUES (7)").unwrap();
        Err::<(), _>("private-rejection")
    });
    let failure = result.unwrap_err();
    assert!(!format!("{failure:?}: {failure}").contains("private-rejection"));
    let WriteError::Indeterminate { reason, error } = failure else {
        panic!("rollback denial is not a confirmed rejection");
    };
    assert_eq!(reason, Some("private-rejection"));
    assert_eq!(error.kind(), ErrorKind::Indeterminate);
    assert!(error.source().unwrap().is::<diesel::result::Error>());
    drop(writer);
    let oracle = rusqlite::Connection::open(&path).unwrap();
    let rows: i64 = oracle
        .query_row("SELECT count(*) FROM items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

#[test]
fn failed_commit_distinguishes_a_completed_rollback_from_a_second_failure() {
    for deny_rollback in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("deferred.sqlite");
        let mut writer = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        writer.batch_execute(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE parents(id INTEGER PRIMARY KEY);
             CREATE TABLE children(parent INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)",
        ).unwrap();
        if deny_rollback {
            writer.on_authorize(|context| match context {
                AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
                    AuthorizerDecision::Deny
                }
                _ => AuthorizerDecision::Allow,
            });
        }
        // This statement succeeds. Only the outer commit checks the foreign key.
        let failed = write(&mut writer, |conn| {
            conn.batch_execute("INSERT INTO children VALUES (7)")
                .unwrap();
            Ok::<_, ()>(())
        })
        .unwrap_err();
        match (deny_rollback, failed) {
            (false, WriteError::Database(error)) => {
                assert_eq!(error.kind(), ErrorKind::Constraint);
                write(&mut writer, |conn| {
                    conn.batch_execute("INSERT INTO parents VALUES (9)")
                })
                .unwrap();
            }
            (
                true,
                WriteError::Indeterminate {
                    reason: None,
                    error,
                },
            ) => {
                assert!(error.source().unwrap().is::<diesel::result::Error>());
                assert!(
                    error
                        .rollback_error()
                        .unwrap()
                        .is::<diesel::result::Error>()
                );
                let Err(WriteError::Database(broken)) = write(&mut writer, |_| Ok::<_, ()>(()))
                else {
                    panic!("a failed rollback must leave this writer unusable");
                };
                assert_eq!(broken.kind(), ErrorKind::WorkerLost);
                assert!(matches!(
                    broken
                        .source()
                        .unwrap()
                        .downcast_ref::<diesel::result::Error>(),
                    Some(diesel::result::Error::BrokenTransactionManager)
                ));
            }
            (_, unexpected) => panic!("unexpected commit result: {unexpected:?}"),
        }
        drop(writer);
        let oracle = rusqlite::Connection::open(path).unwrap();
        let parents: i64 = oracle
            .query_row("SELECT count(*) FROM parents", [], |row| row.get(0))
            .unwrap();
        let children: i64 = oracle
            .query_row("SELECT count(*) FROM children", [], |row| row.get(0))
            .unwrap();
        assert_eq!(parents, i64::from(!deny_rollback));
        assert_eq!(children, 0);
    }
}

#[test]
fn a_caught_rollback_refusal_cannot_turn_a_broken_writer_into_a_commit() {
    use diesel::connection::{AnsiTransactionManager, TransactionManager as _};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("refused.sqlite");
    let mut writer = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    writer
        .batch_execute("CREATE TABLE readings(value INTEGER)")
        .unwrap();
    let result = write(&mut writer, |conn| {
        conn.batch_execute("INSERT INTO readings VALUES (17)")?;
        conn.on_authorize(|action| match action {
            AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        // The database refused the rollback. Diesel now treats the connection as
        // broken even though the caller caught the error and returned success.
        AnsiTransactionManager::rollback_transaction(conn).unwrap_err();
        Ok::<_, diesel::result::Error>(())
    });
    let Err(WriteError::Indeterminate {
        reason: None,
        error,
    }) = result
    else {
        panic!("a broken transaction manager must not acknowledge the write");
    };
    assert_eq!(error.operation(), Operation::Write);
    assert!(matches!(
        error.source().unwrap().downcast_ref(),
        Some(diesel::result::Error::BrokenTransactionManager)
    ));
    drop(writer);
    let oracle = rusqlite::Connection::open(path).unwrap();
    assert_eq!(
        oracle
            .query_row("SELECT count(*) FROM readings", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}
