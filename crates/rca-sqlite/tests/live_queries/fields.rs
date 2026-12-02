//! Keeps an independently held field reader across real query replacements.

use std::{
    future::poll_fn,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{Context, Wake, Waker},
    thread,
};

use rca_sqlite::{ErrorKind, FieldState, LiveField, QueryState};

use super::{LIMIT, ReadGate, Search, Visible, bounded, expected, open, ready, write};

#[test]
fn member_readers_follow_the_field_without_copying_rows_or_starting_queries() {
    use rca_sqlite::{MemberReader, MemberStatus, QueryFamily, Request};
    use std::sync::atomic::AtomicUsize;

    // No Clone implementation: snapshots must pin the published answer.
    #[derive(PartialEq, Eq)]
    struct Article {
        title: String,
        views: i32,
    }

    fn displayed(reader: &MemberReader<Article, str>) -> usize {
        reader.snapshot().value().unwrap().len()
    }

    static READS: AtomicUsize = AtomicUsize::new(0);
    let family = QueryFamily::new(|title: &String, conn| {
        READS.fetch_add(1, Ordering::Relaxed);
        Ok(Article {
            title: title.clone(),
            views: Visible.fetch(conn)?,
        })
    });
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("member.sqlite"));
    let field = LiveField::with_initial(Article {
        title: "Placeholder".into(),
        views: 0,
    });
    let mut title = field.reader().project(|a| a.title.as_str());
    let idle = bounded(title.next()).unwrap();
    assert_eq!(idle.status(), MemberStatus::Idle);
    assert_eq!(idle.value(), Some("Placeholder"));
    assert_eq!(idle.last_good(), None);
    assert_eq!(READS.load(Ordering::Relaxed), 0);

    assert!(bounded(field.replace(&db, family.bind("First".into()))));
    let saved = bounded(title.next()).unwrap();
    assert_eq!(saved.status(), MemberStatus::Ready);
    assert_eq!(saved.last_good(), Some("First"));
    let parent = field.reader().value().unwrap();
    assert!(std::ptr::eq(saved.value().unwrap(), parent.title.as_str()));
    assert!(!format!("{saved:?} {title:?}").contains("First"));
    let mut copy = title.clone();
    assert_eq!(bounded(copy.next()).unwrap().last_good(), Some("First"));
    assert_eq!(displayed(&title), 5);
    assert_eq!(READS.load(Ordering::Relaxed), 1);
    drop(copy);

    // Only the sibling changed. Parent publication legitimately wakes the child.
    write(&db, "UPDATE lists SET visible = 2 WHERE id = 1");
    assert_eq!(bounded(title.next()).unwrap().value(), Some("First"));
    write(&db, "UPDATE lists SET visible = -1 WHERE id = 1");
    let failed = bounded(title.next()).unwrap();
    assert!(
        matches!(failed.status(), MemberStatus::Failed(e) if e.kind() == ErrorKind::Application)
    );
    assert_eq!(failed.last_good(), Some("First"));
    write(&db, "UPDATE lists SET visible = 7 WHERE id = 1");
    assert_eq!(bounded(title.next()).unwrap().status(), MemberStatus::Ready);
    assert!(bounded(field.replace(&db, family.bind("Second".into()))));
    assert_eq!(bounded(title.next()).unwrap().value(), Some("Second"));
    assert_eq!(saved.value(), Some("First"));

    bounded(db.close()).unwrap();
    let closed = bounded(title.next()).unwrap();
    assert_eq!(closed.status(), MemberStatus::Closed(None));
    assert_eq!(closed.last_good(), Some("Second"));
    assert!(bounded(field.replace(&db, family.bind("Third".into()))));
    let rejected = bounded(title.next()).unwrap();
    assert!(matches!(
        rejected.status(),
        MemberStatus::RegistrationFailed(_)
    ));
    assert_eq!(rejected.last_good(), None);
    assert_eq!(rejected.value(), Some("Placeholder"));
    drop(field);
    assert_eq!(bounded(title.next()).unwrap().status(), MemberStatus::Idle);
    assert!(bounded(title.next()).is_none());
    assert_eq!(saved.value(), Some("First"));
}

fn answer<T>(state: FieldState<T>) -> Arc<T> {
    match state {
        FieldState::Observed(query) => ready(query),
        other => panic!("expected a query result from the field, got {other:?}"),
    }
}

/// Arms a waiter before the change. Only its own waker can resume it.
fn after_pending<F: Future>(future: F, change: impl FnOnce()) -> F::Output {
    let mut future = pin!(future);
    let mut change = Some(change);
    bounded(poll_fn(|cx| {
        let outcome = future.as_mut().poll(cx);
        if let Some(change) = change.take() {
            assert!(outcome.is_pending(), "waiter was not armed");
            change();
        }
        outcome
    }))
}

fn read_gate() -> (ReadGate, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (captured, entered) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    (ReadGate { captured, resume }, entered, release)
}

#[test]
fn saved_field_states_outlive_the_binding_without_disclosing_its_query_or_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("saved-field.sqlite"));
    write(
        &db,
        "INSERT INTO cards VALUES (857923, 1);
                INSERT INTO words(rowid, body) VALUES (857923, 'unlisted')",
    );
    let field = LiveField::default();
    let reader = field.reader();
    let idle = reader.snapshot();
    let (gate, entered, release) = read_gate();
    let mut search = Search::new("unlisted");
    search.first = Some(Arc::new(Mutex::new(Some(gate))));
    let mut registration = pin!(field.replace(&db, search));
    assert!(
        registration
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.recv_timeout(LIMIT).unwrap();
    let loading = reader.snapshot();
    let projected = reader.project(Vec::as_slice);
    assert_eq!(
        projected.snapshot().status(),
        rca_sqlite::MemberStatus::Loading
    );
    assert_eq!(projected.snapshot().value(), None);
    release.send(()).unwrap();
    assert!(bounded(registration));
    let observed = reader.snapshot();
    let diagnostics = format!("{field:?} {reader:?} {observed:?}");
    assert!(!diagnostics.contains("857923") && !diagnostics.contains("unlisted"));
    bounded(db.close()).unwrap();
    assert!(bounded(field.replace(&db, Search::new("sun"))));
    let rejected = reader.snapshot();
    field.clear();

    let originals = [idle, loading, observed, rejected];
    let descriptions: std::collections::BTreeSet<_> =
        originals.iter().map(|state| format!("{state:?}")).collect();
    assert_eq!(
        descriptions.len(),
        4,
        "different outcomes should be distinguishable in a diagnostic"
    );
    let copies = originals.clone();
    drop(originals);
    let [idle, loading, observed, rejected] = copies;
    assert!(matches!(idle, FieldState::Idle));
    assert!(matches!(loading, FieldState::Loading));
    assert_eq!(*answer(observed), [857_923]);
    assert!(
        matches!(rejected, FieldState::RegistrationFailed(error) if error.kind() == ErrorKind::Closed)
    );
    assert!(reader.value().is_none());
}

#[test]
fn captured_readers_follow_replacements_and_share_only_one_database_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("readers.sqlite"));
    let sun = Search::new("sun");
    let field = LiveField::with_initial(vec![-1]);
    let mut reader = field.reader();
    let mut peer = reader.clone();
    assert!(matches!(bounded(reader.next()), Some(FieldState::Idle)));
    assert!(matches!(bounded(field.refresh()), FieldState::Idle));
    assert_eq!(*reader.value().unwrap(), [-1]);
    assert_eq!(sun.calls.load(Ordering::Relaxed), 0);

    let lease = bounded(db.observe(sun.clone())).unwrap();
    let first = answer(
        after_pending(reader.next(), || {
            assert!(bounded(field.replace(&db, sun.clone())));
        })
        .unwrap(),
    );
    assert_eq!(*first, expected(&oracle, "sun"));
    assert!(Arc::ptr_eq(&first, &ready(lease.snapshot())));
    assert!(Arc::ptr_eq(&first, &answer(bounded(peer.next()).unwrap())));
    assert!(Arc::ptr_eq(&first, &answer(reader.snapshot())));
    assert_eq!(sun.calls.load(Ordering::Relaxed), 1);
    drop(lease);

    let moon = answer(
        after_pending(reader.next(), || {
            assert!(bounded(field.replace(&db, Search::new("moon"))));
        })
        .unwrap(),
    );
    assert_eq!(*moon, expected(&oracle, "moon"));
    let rebound = answer(
        after_pending(reader.next(), || {
            assert!(bounded(field.replace(&db, sun.clone())));
        })
        .unwrap(),
    );
    assert!(!Arc::ptr_eq(&rebound, &first));
    assert_eq!(*rebound, expected(&oracle, "sun"));

    let changed = answer(
        after_pending(reader.next(), || {
            write(&db, "UPDATE lists SET visible = 1 WHERE id = 2");
        })
        .unwrap(),
    );
    assert_eq!(*changed, expected(&oracle, "sun"));
    assert_eq!(*first, [10]);
    // A refresh can publish equal rows between reads. Only readers of the
    // same publication share an allocation.
    let refreshed = answer(bounded(field.refresh()));
    assert_eq!(*refreshed, *changed);
    assert_eq!(*answer(bounded(peer.next()).unwrap()), *changed);
    assert!(matches!(
        after_pending(reader.next(), || field.clear()),
        Some(FieldState::Idle)
    ));

    // Enduring readers and immutable answers must not keep SQL alive.
    let count = sun.calls.load(Ordering::Relaxed);
    let fresh = bounded(db.observe(sun.clone())).unwrap();
    assert_eq!(sun.calls.load(Ordering::Relaxed), count + 1);
    assert!(!Arc::ptr_eq(&changed, &ready(fresh.snapshot())));
    assert_eq!(*peer.value().unwrap(), [-1]);
    drop(field);
    // The peer had not yet consumed the final idle state.
    assert!(matches!(bounded(peer.next()), Some(FieldState::Idle)));
    assert!(bounded(peer.next()).is_none());
    bounded(db.close()).unwrap();
}

#[test]
fn refresh_preserves_the_good_answer_and_failures_remain_distinguishable() {
    use std::error::Error as _;

    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("status.sqlite"));
    let field = LiveField::new();
    let mut reader = field.reader();
    assert!(reader.value().is_none());
    assert!(bounded(field.replace_latest(&db, Visible)));
    assert_eq!(*answer(bounded(reader.next()).unwrap()), 1);
    let again = after_pending(reader.next(), || {
        assert_eq!(*answer(bounded(field.refresh())), 1);
    });
    let good = answer(again.unwrap());
    assert_eq!(*good, 1);

    write(&db, "UPDATE lists SET visible = -1 WHERE id = 1");
    let check_failure = |state| {
        let FieldState::Observed(QueryState::Failed(error, Some(last))) = state else {
            panic!("expected a failed query with its last good answer");
        };
        assert_eq!(error.kind(), ErrorKind::Application);
        assert_eq!(error.source().unwrap().to_string(), "invalid visibility -1");
        assert!(Arc::ptr_eq(&last, &good));
    };
    check_failure(bounded(reader.next()).unwrap());
    assert!(Arc::ptr_eq(&reader.value().unwrap(), &good));

    // Leave a second evaluation unread. A committed write need not have reached the field yet.
    check_failure(bounded(field.refresh()));
    let (gate, entered, release) = read_gate();
    let mut parked = pin!(db.read_with(move |_| {
        gate.captured.send(()).unwrap();
        gate.resume.recv_timeout(LIMIT).unwrap();
        Ok(())
    }));
    assert!(
        parked
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.recv_timeout(LIMIT).unwrap();
    write(&db, "UPDATE lists SET visible = 7 WHERE id = 1");
    let unread = bounded(reader.next()).unwrap();
    release.send(()).unwrap();
    bounded(parked).unwrap();
    check_failure(unread);
    assert_eq!(*answer(bounded(reader.next()).unwrap()), 7);

    bounded(db.close()).unwrap();
    assert!(matches!(bounded(reader.next()),
        Some(FieldState::Observed(QueryState::Closed(None, Some(last)))) if *last == 7));
    let _installed = bounded(field.replace(&db, Visible));
    assert!(matches!(bounded(reader.next()),
        Some(FieldState::RegistrationFailed(error)) if error.kind() == ErrorKind::Closed));
}

#[test]
fn a_parked_refresh_cannot_return_or_publish_an_obsolete_answer_after_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let (old, _) = open(&dir.path().join("refresh-old.sqlite"));
    let (new, oracle) = open(&dir.path().join("refresh-new.sqlite"));
    write(&new, "UPDATE lists SET visible = 1 WHERE id = 2");
    let gate = Arc::new(Mutex::new(None));
    let mut search = Search::new("sun");
    search.first = Some(Arc::clone(&gate));
    let field = LiveField::new();
    assert!(bounded(field.replace_latest(&old, search.clone())));
    let mut reader = field.reader();
    let first = answer(bounded(reader.next()).unwrap());
    assert_eq!(*first, [10]);

    let (park, entered, release) = read_gate();
    *gate.lock().unwrap() = Some(park);
    let mut refresh = pin!(field.refresh());
    assert!(
        refresh
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.recv_timeout(LIMIT).unwrap();
    assert!(Arc::ptr_eq(&answer(reader.snapshot()), &first));
    assert!(Arc::ptr_eq(&reader.value().unwrap(), &first));
    assert_eq!(search.calls.load(Ordering::Relaxed), 2);

    assert!(bounded(field.replace(&new, Search::new("moon"))));
    assert!(bounded(field.replace(&new, Search::new("sun"))));
    let current = answer(bounded(reader.next()).unwrap());
    assert_eq!(*current, expected(&oracle, "sun"));
    release.send(()).unwrap();
    // A later job on the same reader proves its old refresh finished. Leave
    // the refresh future unpolled: it must not keep the retired lease alive.
    bounded(old.read_with(|_| Ok(()))).unwrap();
    let before = search.calls.load(Ordering::Relaxed);
    let fresh = bounded(old.observe(search.clone())).unwrap();
    assert_eq!(search.calls.load(Ordering::Relaxed), before + 1);
    assert_eq!(*ready(fresh.snapshot()), [10]);
    assert!(Arc::ptr_eq(&current, &answer(bounded(refresh))));
    assert!(
        pin!(reader.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    bounded(old.close()).unwrap();
    bounded(new.close()).unwrap();
}

#[test]
fn an_older_acknowledgement_cannot_take_the_new_loading_lease() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("overlap.sqlite"));
    let field = LiveField::new();
    let reader = field.reader();
    let (gate, entered, release) = read_gate();
    let mut first = Search::new("sun");
    first.first = Some(Arc::new(Mutex::new(Some(gate))));
    let mut old = pin!(field.replace(&db, first));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(old.as_mut().poll(&mut cx).is_pending());
    entered.recv_timeout(LIMIT).unwrap();

    // Both registrations use the same reader worker. The second is loading
    // but cannot start SQL while the first is parked.
    let mut new = pin!(field.replace(&db, Search::new("moon")));
    assert!(new.as_mut().poll(&mut cx).is_pending());
    release.send(()).unwrap();
    assert!(!bounded(old));
    assert!(matches!(reader.snapshot(), FieldState::Loading));
    assert!(bounded(new));
    assert_eq!(*answer(reader.snapshot()), expected(&oracle, "moon"));
    bounded(db.close()).unwrap();
}

#[test]
fn delayed_registration_success_rejection_and_drop_cannot_change_the_new_a() {
    enum Retire {
        FinishBeforeReplacement,
        FinishAfterReplacement,
        Reject,
        Drop,
    }
    for retirement in [
        Retire::FinishBeforeReplacement,
        Retire::FinishAfterReplacement,
        Retire::Reject,
        Retire::Drop,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (old, _) = open(&dir.path().join("old.sqlite"));
        let (new, oracle) = open(&dir.path().join("new.sqlite"));
        write(&new, "UPDATE lists SET visible = 1 WHERE id = 2");
        let (gate, entered, release) = read_gate();
        let mut original = Search::new("sun");
        original.first = Some(Arc::new(Mutex::new(Some(gate))));

        let field = LiveField::new();
        let mut reader = field.reader();
        let member = reader.project(Vec::as_slice);
        let mut pending = Box::pin(field.replace(&old, original.clone()));
        assert!(
            pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        entered.recv_timeout(LIMIT).unwrap();
        assert!(matches!(reader.snapshot(), FieldState::Loading));
        if matches!(retirement, Retire::FinishBeforeReplacement) {
            release.send(()).unwrap();
            bounded(old.read_with(|_| Ok(()))).unwrap();
        }
        assert!(bounded(field.replace(&new, Search::new("moon"))));
        assert!(bounded(field.replace(&new, Search::new("sun"))));
        let current = answer(bounded(reader.next()).unwrap());
        assert_eq!(*current, expected(&oracle, "sun"));
        let saved = member.snapshot();

        match retirement {
            Retire::FinishAfterReplacement | Retire::FinishBeforeReplacement => {
                let finished_late = matches!(retirement, Retire::FinishAfterReplacement);
                if finished_late {
                    release.send(()).unwrap();
                    bounded(old.read_with(|_| Ok(()))).unwrap();
                }
                // The SQLite worker has returned its reply. An unpolled
                // superseded registration must no longer own the old lease.
                assert_eq!(original.calls.load(Ordering::Relaxed), 1);
                let fresh = bounded(old.observe(original.clone())).unwrap();
                assert_eq!(*ready(fresh.snapshot()), [10]);
                assert_eq!(original.calls.load(Ordering::Relaxed), 2);
                let installed = bounded(pending);
                if finished_late {
                    assert!(!installed);
                }
            }
            Retire::Reject => {
                let mut closing = pin!(old.close());
                assert!(
                    closing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                release.send(()).unwrap();
                bounded(closing).unwrap();
                assert!(!bounded(pending));
            }
            Retire::Drop => {
                drop(pending);
                release.send(()).unwrap();
            }
        }
        bounded(old.close()).unwrap();
        assert!(Arc::ptr_eq(&current, &answer(reader.snapshot())));
        // No obsolete change to consume, and the latest subscription is still live.
        let changed = answer(
            after_pending(reader.next(), || {
                write(&new, "UPDATE lists SET visible = 0 WHERE id = 1");
            })
            .unwrap(),
        );
        assert_eq!(*changed, expected(&oracle, "sun"));
        assert_eq!(member.snapshot().last_good(), Some(changed.as_slice()));
        assert_eq!(saved.last_good(), Some(current.as_slice()));
        bounded(new.close()).unwrap();
    }
}

#[test]
fn an_outside_reader_can_replace_a_binding_before_its_installation_wake_returns() {
    let dir = tempfile::tempdir().unwrap();
    let (old, _) = open(&dir.path().join("wake-old.sqlite"));
    let (new, _) = open(&dir.path().join("wake-new.sqlite"));
    write(&new, "UPDATE lists SET visible = 1 WHERE id = 2");
    let field = LiveField::new();
    let mut reader = field.reader();
    let peer = field.reader();
    let (gate, started, release) = read_gate();
    let mut search = Search::new("sun");
    search.first = Some(Arc::new(Mutex::new(Some(gate))));
    let mut original = pin!(field.replace(&old, search));
    assert!(
        original
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    started.recv_timeout(LIMIT).unwrap();
    assert!(matches!(bounded(reader.next()), Some(FieldState::Loading)));

    // Arm only for installation: the initial loading notification has already happened.
    let (parked, notified, acknowledge) = parked_wake();
    let waker = Waker::from(Arc::clone(&parked));
    let mut waiting = pin!(reader.next());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let field = &field;
    let replacement = &new;
    let newest = thread::scope(|scope| {
        let outside = scope.spawn(move || {
            notified.recv_timeout(LIMIT).unwrap();
            assert_eq!(*answer(peer.snapshot()), [10]);
            assert!(bounded(field.replace(replacement, Search::new("moon"))));
            assert_eq!(*answer(peer.snapshot()), [30]);
            assert!(bounded(field.replace(replacement, Search::new("sun"))));
            let newest = answer(peer.snapshot());
            assert_eq!(*newest, [10, 20]);
            acknowledge.send(()).unwrap();
            newest
        });
        release.send(()).unwrap();
        assert!(bounded(original));
        outside.join().unwrap()
    });

    assert!(
        parked.acknowledged.load(Ordering::Relaxed),
        "the outside reader could not replace the binding until the wake returned"
    );
    assert!(Arc::ptr_eq(&newest, &answer(bounded(waiting).unwrap())));
    assert!(Arc::ptr_eq(&newest, &answer(field.reader().snapshot())));
    bounded(old.close()).unwrap();
    bounded(new.close()).unwrap();
}

/// Keeps the notifying thread parked until an outside reader acknowledges.
struct ParkWake {
    entered: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
    acknowledged: AtomicBool,
}

impl Wake for ParkWake {
    fn wake(self: Arc<Self>) {
        if self.entered.send(()).is_ok() && self.resume.lock().unwrap().recv_timeout(LIMIT).is_ok()
        {
            self.acknowledged.store(true, Ordering::Relaxed);
        }
    }
}

fn parked_wake() -> (Arc<ParkWake>, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered, notified) = mpsc::channel();
    let (acknowledge, resume) = mpsc::channel();
    let parked = Arc::new(ParkWake {
        entered,
        resume: Mutex::new(resume),
        acknowledged: AtomicBool::new(false),
    });
    (parked, notified, acknowledge)
}

#[test]
fn clearing_during_the_loading_wake_does_not_run_the_abandoned_query() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("before-admission.sqlite"));
    let search = Search::new("sun");
    let field = LiveField::new();
    let mut reader = field.reader();
    assert!(matches!(bounded(reader.next()), Some(FieldState::Idle)));
    let (parked, notified, acknowledge) = parked_wake();
    let waker = Waker::from(Arc::clone(&parked));
    let mut waiting = pin!(reader.next());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let owner = &field;
    thread::scope(|scope| {
        let peer = scope.spawn(move || {
            notified.recv_timeout(LIMIT).unwrap();
            assert!(matches!(owner.reader().snapshot(), FieldState::Loading));
            owner.clear();
            acknowledge.send(()).unwrap();
        });
        assert!(!bounded(field.replace(&db, search.clone())));
        peer.join().unwrap();
    });
    assert!(parked.acknowledged.load(Ordering::Relaxed));
    assert!(matches!(bounded(waiting), Some(FieldState::Idle)));
    bounded(db.read_with(|_| Ok(()))).unwrap();
    assert_eq!(search.calls.load(Ordering::Relaxed), 0);
    assert!(bounded(field.replace(&db, search.clone())));
    assert_eq!(*field.reader().value().unwrap(), expected(&oracle, "sun"));
    assert_eq!(search.calls.load(Ordering::Relaxed), 1);
    bounded(db.close()).unwrap();
}

#[test]
fn clearing_a_queued_registration_skips_its_fetch_without_dropping_the_future() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("queued.sqlite"));
    let (gate, entered, release) = read_gate();
    let mut busy = pin!(db.read_with(move |_| {
        gate.captured.send(()).unwrap();
        gate.resume.recv_timeout(LIMIT).unwrap();
        Ok(())
    }));
    assert!(
        busy.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.recv_timeout(LIMIT).unwrap();

    let field = LiveField::new();
    let reader = field.reader();
    let search = Search::new("sun");
    let mut queued = pin!(field.replace(&db, search.clone()));
    assert!(
        queued
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(matches!(reader.snapshot(), FieldState::Loading));
    field.clear();
    release.send(()).unwrap();
    bounded(busy).unwrap();
    // The later reader job finishes before we ever repoll the old future.
    assert_eq!(bounded(db.read(Visible)).unwrap(), 1);
    assert_eq!(search.calls.load(Ordering::Relaxed), 0);
    assert!(!bounded(queued));
    assert!(matches!(reader.snapshot(), FieldState::Idle));
    bounded(db.close()).unwrap();
}

#[test]
fn a_commit_during_replacement_reaches_the_original_field_reader_without_refresh() {
    for change in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, oracle) = open(&dir.path().join("replace-commit.sqlite"));
        let field = LiveField::new();
        let mut reader = field.reader();
        assert!(bounded(field.replace(&db, Search::new("sun"))));
        assert_eq!(*answer(bounded(reader.next()).unwrap()), [10]);

        let (gate, captured, release) = read_gate();
        let mut moon = Search::new("moon");
        moon.first = Some(Arc::new(Mutex::new(Some(gate))));
        let mut replace = pin!(field.replace(&db, moon.clone()));
        assert!(
            replace
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        captured.recv_timeout(LIMIT).unwrap();
        assert!(matches!(bounded(reader.next()), Some(FieldState::Loading)));
        let original = expected(&oracle, "moon");
        assert_eq!(original, [30]);
        if change {
            write(&db, "UPDATE words SET body = 'moon' WHERE rowid = 10");
        }
        let committed = expected(&oracle, "moon");
        assert_eq!(moon.calls.load(Ordering::Relaxed), 1);
        assert!(matches!(reader.snapshot(), FieldState::Loading));
        release.send(()).unwrap();
        assert!(bounded(replace));

        let mut result = answer(bounded(reader.next()).unwrap());
        if change && *result == original {
            // Both deliveries are legal; a slower subscriber can skip the first.
            result = answer(bounded(reader.next()).unwrap());
        }
        assert_eq!(*result, committed);
        if change {
            assert_eq!(*result, [10, 30]);
        } else {
            assert_eq!(bounded(db.read(Visible)).unwrap(), 1);
            assert_eq!(moon.calls.load(Ordering::Relaxed), 1);
        }
        bounded(db.close()).unwrap();
    }
}

#[test]
fn cancelling_the_current_load_restores_idle_without_confusing_it_with_an_empty_result() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("cancel.sqlite"));
    let field = LiveField::with_initial(vec![-1]);
    let mut reader = field.reader();
    let (gate, entered, release) = read_gate();
    let mut search = Search::new("sun");
    search.first = Some(Arc::new(Mutex::new(Some(gate))));

    let mut pending = Box::pin(field.replace(&db, search));
    assert!(
        pending
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.recv_timeout(LIMIT).unwrap();
    assert!(matches!(bounded(reader.next()), Some(FieldState::Loading)));
    assert_eq!(*reader.value().unwrap(), [-1]);
    assert!(matches!(
        after_pending(reader.next(), || drop(pending)),
        Some(FieldState::Idle)
    ));
    release.send(()).unwrap();

    assert!(bounded(field.replace(&db, Search::new("eclipse"))));
    assert!(answer(bounded(reader.next()).unwrap()).is_empty());
    assert!(reader.value().unwrap().is_empty());
    bounded(db.close()).unwrap();
}

#[cfg(feature = "rca")]
#[test]
fn a_captured_rca_reader_sees_the_new_binding_without_an_action() {
    use rca_sqlite::FieldReader;

    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("capture.sqlite"));
    let field = LiveField::new();
    let captured = field.shared_reader();
    assert!(matches!(
        captured.read(FieldReader::snapshot).unwrap(),
        FieldState::Idle
    ));
    for term in ["sun", "moon", "sun"] {
        let search = Search::new(term);
        assert!(bounded(field.replace(&db, search.clone())));
        let current = answer(captured.read(FieldReader::snapshot).unwrap());
        assert_eq!(*current, expected(&oracle, term));
        assert_eq!(search.calls.load(Ordering::Relaxed), 1);
    }
    bounded(db.close()).unwrap();
}
