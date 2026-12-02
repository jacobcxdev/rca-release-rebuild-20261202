//! Separates failures before dispatch, after callback entry, and during automatic refresh.

use std::io;
use std::sync::{Arc, mpsc};
use std::task::{Wake, Waker};

use diesel::{
    RunQueryDsl,
    connection::SimpleConnection,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};

use super::{LIMIT, open, pending, spawn_native, wait};
use crate::workers::Workers;
use crate::{Database, Error, ErrorKind, Operation, QueryState, ReadResult, Request, WriteError};

struct PanicWake;

impl Wake for PanicWake {
    fn wake(self: Arc<Self>) {
        panic!("capacity waiter unwound");
    }
}

/// Panics on drop to test what happens when discarding a panic payload.
pub(super) struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("panic payload destructor unwound");
    }
}

#[test]
fn lost_reply_after_writer_entry_is_unknown_and_does_not_strand_the_next_write() {
    let (_dir, workers) = open(spawn_native);
    let (entered, started) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let mut active = Box::pin(workers.write(move |conn| -> Result<(), ()> {
        conn.batch_execute("CREATE TABLE discarded(id INTEGER)")
            .unwrap();
        entered.send(()).unwrap();
        parked.recv_timeout(LIMIT).unwrap();
        std::panic::panic_any(PanicOnDrop);
    }));
    pending(active.as_mut(), Waker::noop());
    started.recv_timeout(LIMIT).unwrap();
    let mut queued =
        Box::pin(workers.write(|_| -> Result<(), ()> { panic!("unstarted closure ran") }));
    pending(queued.as_mut(), Waker::noop());
    resume.send(()).unwrap();
    assert!(
        matches!(wait(active), Err(WriteError::Indeterminate { reason: None, error }) if error.kind() == ErrorKind::WorkerLost)
    );
    assert!(
        matches!(wait(queued), Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost)
    );
    assert_eq!(
        wait(workers.close()).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );
    assert_eq!(
        wait(workers.read(|_| Ok(()))).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );
}

#[test]
fn writer_capacity_panic_rejects_the_just_dequeued_write_before_entry() {
    let (_dir, workers) = open(spawn_native);
    let (entered, started) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let mut active = Box::pin(workers.write(move |_| {
        entered.send(()).unwrap();
        parked.recv_timeout(LIMIT).unwrap();
        Ok::<_, ()>(())
    }));
    pending(active.as_mut(), Waker::noop());
    started.recv_timeout(LIMIT).unwrap();
    let mut queued =
        Box::pin(workers.write(|_| -> Result<(), ()> { panic!("dequeued callback ran") }));
    pending(queued.as_mut(), Waker::noop());
    let mut blocked =
        Box::pin(workers.write(|_| -> Result<(), ()> { panic!("unadmitted callback ran") }));
    pending(blocked.as_mut(), &Waker::from(Arc::new(PanicWake)));
    resume.send(()).unwrap();
    wait(active).unwrap();
    assert!(
        matches!(wait(queued), Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost)
    );
    assert!(
        matches!(wait(blocked), Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost)
    );
    assert_eq!(
        wait(workers.close()).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );
}

#[test]
fn reader_capacity_panic_wakes_both_queued_and_unadmitted_callers() {
    for request in [None, Some(RejectChanged)] {
        let (_dir, workers) = open(spawn_native);
        let db = Database { workers };
        let subscription = request.map(|request| {
            let mut subscription = wait(db.observe(request)).unwrap();
            assert!(
                matches!(wait(subscription.next()), Some(QueryState::Ready(value)) if *value == 0)
            );
            subscription
        });

        panic_while_freeing_reader_capacity(&db.workers);

        if let Some(mut subscription) = subscription {
            let Some(QueryState::Closed(Some(cause), Some(last))) = wait(subscription.next())
            else {
                panic!("reader loss must close the live query with its last value");
            };
            assert_eq!(cause.kind(), ErrorKind::WorkerLost);
            assert_eq!(cause.operation(), Operation::Read);
            assert_eq!(*last, 0);
            assert!(wait(subscription.next()).is_none());
        }
        assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
    }
}

fn panic_while_freeing_reader_capacity(workers: &Workers) {
    let (entered, started) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let mut active = Box::pin(workers.read(move |_| {
        entered.send(()).unwrap();
        parked.recv_timeout(LIMIT).unwrap();
        Ok(())
    }));
    pending(active.as_mut(), Waker::noop());
    started.recv_timeout(LIMIT).unwrap();
    let mut queued = Box::pin(workers.read::<()>(|_| panic!("dequeued read ran")));
    pending(queued.as_mut(), Waker::noop());
    let mut blocked = Box::pin(workers.read::<()>(|_| panic!("unadmitted read ran")));
    pending(blocked.as_mut(), &Waker::from(Arc::new(PanicWake)));
    resume.send(()).unwrap();
    wait(active).unwrap();
    for error in [wait(queued).unwrap_err(), wait(blocked).unwrap_err()] {
        assert_eq!(error.kind(), ErrorKind::WorkerLost);
        assert_eq!(error.operation(), Operation::Read);
    }
}

struct ReenterOnDrop(Workers, mpsc::Sender<ErrorKind>);

impl Drop for ReenterOnDrop {
    fn drop(&mut self) {
        self.1
            .send(wait(self.0.close()).unwrap_err().kind())
            .unwrap();
        std::panic::panic_any(PanicOnDrop);
    }
}

#[test]
fn discarded_capture_cannot_join_its_cleanup_thread_or_strand_close() {
    let (_dir, workers) = open(spawn_native);
    let (entered, started) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let mut active = Box::pin(workers.read(move |_| {
        entered.send(()).unwrap();
        parked.recv_timeout(LIMIT).unwrap();
        Ok(())
    }));
    pending(active.as_mut(), Waker::noop());
    started.recv_timeout(LIMIT).unwrap();
    let (signal, rejected) = mpsc::channel();
    let capture = ReenterOnDrop(workers.clone(), signal);
    let mut queued = Box::pin(workers.read(move |_| {
        drop(capture);
        Ok(())
    }));
    pending(queued.as_mut(), Waker::noop());
    let mut closing = Box::pin(workers.close());
    pending(closing.as_mut(), Waker::noop());
    // The reader remains parked. Only the cleanup thread can drop this capture.
    assert_eq!(rejected.recv_timeout(LIMIT).unwrap(), ErrorKind::Reentrant);
    assert_eq!(wait(queued).unwrap_err().kind(), ErrorKind::WorkerLost);
    resume.send(()).unwrap();
    wait(active).unwrap();
    assert_eq!(wait(closing).unwrap_err().kind(), ErrorKind::WorkerLost);
}

#[derive(diesel::QueryableByName)]
struct Version {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    user_version: i32,
}

/// Rejects the query once the application writes the new version.
#[derive(PartialEq, Eq, Hash)]
struct RejectChanged;

impl Request for RejectChanged {
    type Output = i32;

    fn fetch(&self, conn: &mut diesel::SqliteConnection) -> ReadResult<i32> {
        let version = diesel::sql_query("PRAGMA user_version")
            .get_result::<Version>(conn)?
            .user_version;
        if version == 0 {
            Ok(version)
        } else {
            Err(Error::application(io::Error::other("unexpected version")))
        }
    }
}

#[test]
fn unusable_read_transaction_terminates_initial_registration_and_automatic_refresh() {
    enum Admission {
        Observation,
        Field,
        Refresh,
    }
    for admission in [Admission::Observation, Admission::Field, Admission::Refresh] {
        let dir = tempfile::tempdir().unwrap();
        let db = wait(
            Database::builder(dir.path().join("rollback.sqlite"))
                .create_if_missing(true)
                .configure_connections(|conn| {
                    conn.on_authorize(|ctx| match ctx {
                        AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
                            AuthorizerDecision::Deny
                        }
                        _ => AuthorizerDecision::Allow,
                    });
                    Ok::<_, io::Error>(())
                })
                .open(),
        )
        .unwrap();
        let change =
            || wait(db.write(|conn| conn.batch_execute("PRAGMA user_version = 1"))).unwrap();
        if matches!(admission, Admission::Observation | Admission::Field) {
            change();
            let error = if matches!(admission, Admission::Field) {
                let field = crate::LiveField::new();
                assert!(wait(field.replace(&db, RejectChanged)));
                let reader = field.reader();
                assert!(reader.value().is_none());
                let crate::FieldState::RegistrationFailed(cause) = reader.snapshot() else {
                    panic!("a failed registration cannot publish a query or its rows");
                };
                cause
            } else {
                wait(db.observe(RejectChanged)).unwrap_err()
            };
            assert_eq!(error.kind(), ErrorKind::WorkerLost);
            assert!(std::error::Error::source(&error).unwrap().is::<Error>());
            assert!(error.rollback_error().is_some());
        } else {
            let mut subscription = wait(db.observe(RejectChanged)).unwrap();
            assert!(
                matches!(wait(subscription.next()), Some(QueryState::Ready(value)) if *value == 0)
            );
            change();
            let Some(QueryState::Closed(Some(cause), Some(last))) = wait(subscription.next())
            else {
                panic!("failed refresh rollback must terminate the lease");
            };
            assert_eq!(*last, 0);
            assert_eq!(cause.kind(), ErrorKind::WorkerLost);
            assert!(cause.rollback_error().is_some());
        }
        assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
    }
}

#[test]
fn a_busy_begin_rejects_the_write_without_retiring_either_worker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("busy.sqlite");
    let db = wait(
        Database::builder(&path)
            .create_if_missing(true)
            .configure_connections(|conn| {
                conn.set_busy_timeout(std::time::Duration::ZERO);
                Ok::<_, io::Error>(())
            })
            .open(),
    )
    .unwrap();
    let contender = rusqlite::Connection::open(path).unwrap();
    contender.execute_batch("BEGIN IMMEDIATE").unwrap();
    let error = wait(db.write(|_| -> Result<(), ()> { panic!("failed begin ran the callback") }))
        .unwrap_err();
    assert!(matches!(error, WriteError::Database(error) if error.kind() != ErrorKind::WorkerLost));
    contender.execute_batch("ROLLBACK").unwrap();
    wait(db.write(|conn| conn.batch_execute("PRAGMA user_version = 7"))).unwrap();
    assert_eq!(
        contender
            .query_row("PRAGMA user_version", [], |row| row.get::<_, i32>(0))
            .unwrap(),
        7
    );
    wait(db.close()).unwrap();
}
