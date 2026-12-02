//! Exercises overlapping registrations and cancellation while the reader holds a snapshot.

use std::{
    pin::Pin,
    sync::{Arc, Mutex, atomic::Ordering, mpsc},
    task::{Context, Waker},
};

use rca_sqlite::ErrorKind;

use super::{LIMIT, ReadGate, Search, bounded, expected, next, open, ready};

/// Pauses exactly one fetch after SQLite returned its rows.
fn gate(search: &mut Search) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (captured, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    search.first = Some(Arc::new(Mutex::new(Some(ReadGate { captured, resume }))));
    (started, release)
}

/// Drives admission without waiting for the parked reader to reply.
fn pending<F: Future>(future: Pin<&mut F>) {
    assert!(
        future
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[test]
fn overlapping_registrations_share_the_initial_fetch_and_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("concurrent.sqlite"));
    let mut search = Search::new("sun");
    let (started, release) = gate(&mut search);
    let mut first = Box::pin(db.observe(search.clone()));
    pending(first.as_mut());
    started.recv_timeout(LIMIT).unwrap();
    let mut peer = Box::pin(db.observe_latest(search.clone()));
    pending(peer.as_mut());
    release.send(()).unwrap();

    let mut first = bounded(first).unwrap();
    let mut peer = bounded(peer).unwrap();
    let initial = next(&mut first);
    assert_eq!(*initial, expected(&oracle, "sun"));
    assert!(Arc::ptr_eq(&initial, &next(&mut peer)));
    assert_eq!(search.calls.load(Ordering::Relaxed), 1);
    bounded(db.close()).unwrap();
}

#[test]
fn dropping_the_close_waiter_cannot_reopen_an_in_flight_registration() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("closing.sqlite"));
    let mut search = Search::new("sun");
    let (started, release) = gate(&mut search);
    let mut first = Box::pin(db.observe(search.clone()));
    pending(first.as_mut());
    started.recv_timeout(LIMIT).unwrap();
    let mut queued = Box::pin(db.observe_latest(search.clone()));
    pending(queued.as_mut());

    let mut close = Box::pin(db.close());
    pending(close.as_mut());
    drop(close);
    release.send(()).unwrap();
    assert_eq!(bounded(first).unwrap_err().kind(), ErrorKind::Closed);
    assert_eq!(bounded(queued).unwrap_err().kind(), ErrorKind::Closed);
    bounded(db.close()).unwrap();
    assert_eq!(search.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn dropping_the_last_lease_during_refresh_does_not_keep_its_query_alive() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("refresh.sqlite"));
    let mut search = Search::new("sun");
    let gate = Arc::new(Mutex::new(None));
    search.first = Some(Arc::clone(&gate));
    let lease = bounded(db.observe(search.clone())).unwrap();
    let old = Arc::downgrade(&ready(lease.snapshot()));

    let (captured, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    *gate.lock().unwrap() = Some(ReadGate { captured, resume });
    let mut refresh = Box::pin(lease.refresh());
    pending(refresh.as_mut());
    started.recv_timeout(LIMIT).unwrap();
    drop(refresh);
    drop(lease);
    release.send(()).unwrap();

    let new = bounded(db.observe(search.clone())).unwrap();
    assert_eq!(*ready(new.snapshot()), expected(&oracle, "sun"));
    assert_eq!(search.calls.load(Ordering::Relaxed), 3);
    assert!(old.upgrade().is_none());
    bounded(db.close()).unwrap();
}
