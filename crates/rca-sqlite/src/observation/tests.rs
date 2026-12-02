//! Challenges refresh results when a reader or the whole owner stops accepting work.

use std::pin::pin;
use std::sync::{Arc, mpsc};
use std::task::{Context, Waker};
use std::time::Duration;

use futures_executor::block_on;

use crate::{Database, ErrorKind, QueryState, ReadResult, Request, WriteError};

#[derive(PartialEq, Eq, Hash)]
struct Secret;

const VALUE: &str = "private row contents";

impl Request for Secret {
    type Output = &'static str;
    fn fetch(&self, _: &mut diesel::SqliteConnection) -> ReadResult<Self::Output> {
        Ok(VALUE)
    }
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("lease.sqlite"))
            .create_if_missing(true)
            .open(),
    )
    .unwrap();
    (dir, db)
}

#[test]
fn reentrant_refresh_keeps_the_last_good_value_without_publishing_a_failure() {
    let (_dir, db) = open();
    let live = Arc::new(block_on(db.observe(Secret)).unwrap());
    let original = live.snapshot().last_good().cloned().unwrap();
    assert!(!format!("{live:?}").contains(VALUE));
    let from_reader = Arc::clone(&live);
    let refusal = block_on(db.read_with(move |_| Ok(block_on(from_reader.refresh())))).unwrap();
    assert!(!format!("{refusal:?}").contains(VALUE));
    assert!(matches!(refusal, QueryState::Failed(error, Some(stale))
        if error.kind() == ErrorKind::Reentrant && Arc::ptr_eq(&stale, &original)));
    assert!(matches!(live.snapshot(), QueryState::Ready(row) if Arc::ptr_eq(&row, &original)));

    block_on(db.close()).unwrap();
    let terminal = block_on(live.refresh());
    assert!(!format!("{terminal:?}").contains(VALUE));
    assert!(
        matches!(terminal, QueryState::Closed(None, Some(row)) if Arc::ptr_eq(&row, &original))
    );
}

#[test]
fn refresh_rejected_before_terminal_publication_waits_for_the_real_close_outcome() {
    const LIMIT: Duration = Duration::from_secs(5);
    for lose_writer in [false, true] {
        let (_dir, db) = open();
        let live = block_on(db.observe(Secret)).unwrap();
        let (entered, started) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let mut reading = pin!(db.read_with(move |_| {
            entered.send(()).unwrap();
            resume.recv_timeout(LIMIT).unwrap();
            Ok(())
        }));
        let mut context = Context::from_waker(Waker::noop());
        assert!(reading.as_mut().poll(&mut context).is_pending());
        started.recv_timeout(LIMIT).unwrap();
        if lose_writer {
            let failed = block_on(db.write(|_| -> Result<(), ()> { panic!("writer failed") }));
            assert!(matches!(failed, Err(WriteError::Indeterminate { .. })));
        }
        let mut closing = pin!(db.close());
        assert!(closing.as_mut().poll(&mut context).is_pending());
        assert!(matches!(live.snapshot(), QueryState::Ready(_)));
        let mut refresh = pin!(live.refresh());
        assert!(refresh.as_mut().poll(&mut context).is_pending());

        release.send(()).unwrap();
        block_on(reading).unwrap();
        let QueryState::Closed(cause, Some(row)) = block_on(refresh) else {
            panic!("refresh returned before terminal publication")
        };
        assert_eq!(*row, VALUE);
        assert_eq!(
            cause.map(|error| error.kind()),
            lose_writer.then_some(ErrorKind::WorkerLost)
        );
        assert_eq!(block_on(closing).is_err(), lose_writer);
    }
}

#[cfg(feature = "rca")]
#[test]
fn retired_feature_refresh_cannot_restart_an_observation() {
    let (_dir, db) = open();
    let live = block_on(db.observe(Secret)).unwrap();
    let retired = live.refresh_handle();
    drop(live);
    assert!(retired.0.upgrade().is_none());
    block_on(retired.refresh());
    block_on(db.close()).unwrap();
}
