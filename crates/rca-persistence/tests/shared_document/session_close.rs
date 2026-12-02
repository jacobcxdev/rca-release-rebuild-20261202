//! Checks that session close retains and polls every physical join across waiter changes.

use super::*;

// Catches treating an aborted delivery or a dropped close waiter as a physical
// backend join, and closing a backend other than the reducer's exact resource.
#[test]
fn session_close_retains_the_exact_backend_join_across_waiter_drop() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let _ = store.send(SharedDocumentAction::abort()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let mut closing = Box::pin(session.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        assert!(backend.state.lock().unwrap().closed);
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(
            resumed
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        backend.complete(0, Ok(present(2, 99)));
        resumed.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    runtime.run_until_stalled().unwrap();
}

// Catches retaining only one failed join, completing close before every physical
// join, or losing the original causes when close waiters and owners disappear.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps the failed-join, dropped-waiter and retained-error lifetime sequence together"
)]
fn close_retains_all_failed_joins_until_every_debt_finishes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let cancellations = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let mut completions = Vec::new();
    let mut physical_owners = Vec::new();
    let mut subscriptions = Vec::new();
    for index in 0..2 {
        let (completion, join) = controlled_future();
        let physical_owner = Arc::new(());
        physical_owners.push(Arc::downgrade(&physical_owner));
        let cancelling = Arc::clone(&cancellations);
        let reentrant = session.clone();
        subscriptions.push(
            owner
                .observe_changes::<StorageError, _, _, _>(|_| {
                    (
                        SharedUpdate::Present(()),
                        move || {
                            cancelling[index].fetch_add(1, Ordering::SeqCst);
                        },
                        async move {
                            // A nested close must not claim that the debt currently
                            // being polled by the outer close has already finished.
                            let mut nested = Box::pin(reentrant.close());
                            assert!(
                                nested
                                    .as_mut()
                                    .poll(&mut Context::from_waker(Waker::noop()))
                                    .is_pending()
                            );
                            drop(nested);
                            let outcome = join.await.map_err(|_cause| StorageError(80))?;
                            drop(physical_owner);
                            outcome
                        },
                    )
                })
                .unwrap(),
        );
        completions.push(completion);
    }
    for subscription in &subscriptions {
        assert_eq!(format!("{subscription:?}"), "DocumentSubscription { .. }");
        assert!(subscription.status().is_pending());
    }
    let mut closing = Box::pin(session.close());
    assert!(
        closing
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(backend.state.lock().unwrap().closed);
    assert!(
        subscriptions
            .iter()
            .all(|guard| guard.status().is_cancelled())
    );
    assert_eq!(
        cancellations
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [1, 1]
    );
    assert!(
        physical_owners
            .iter()
            .all(|owner| owner.upgrade().is_some())
    );

    completions
        .pop()
        .unwrap()
        .complete(Err(StorageError(82)))
        .unwrap();
    assert!(
        closing
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(physical_owners[0].upgrade().is_some());
    assert!(physical_owners[1].upgrade().is_none());
    drop(closing);
    drop(subscriptions);
    drop(owner);
    let mut resumed = Box::pin(session.close());
    let mut concurrent = Box::pin(session.close());
    for closing in [&mut resumed, &mut concurrent] {
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert!(physical_owners[0].upgrade().is_some());
    completions
        .pop()
        .unwrap()
        .complete(Err(StorageError(81)))
        .unwrap();
    let outcomes = [
        block_on(resumed),
        block_on(concurrent),
        block_on(session.close()),
    ]
    .map(Result::unwrap_err);
    assert!(
        physical_owners
            .iter()
            .all(|owner| owner.upgrade().is_none())
    );
    assert_eq!(
        cancellations
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [1, 1]
    );
    block_on(runtime.run(store.shutdown())).unwrap().unwrap();
    drop(store);
    drop(session);

    for outcome in &outcomes {
        let display = outcome.to_string();
        assert_ne!(display, "");
        assert!(!display.contains("storage failure 81"));
        assert!(!display.contains("storage failure 82"));
        assert_eq!(outcome.failures().len(), 2);
        let mut identities: Vec<_> = outcome
            .failures()
            .iter()
            .map(|failure| {
                let error = failure.error().downcast_ref::<StorageError>().unwrap();
                assert_eq!(format!("{failure:?}"), "SessionFailure { .. }");
                let display = failure.to_string();
                assert_ne!(display, "");
                assert!(!display.contains(&error.to_string()));
                assert_ne!(display, error.to_string());
                assert!(std::ptr::eq(
                    error,
                    failure
                        .source()
                        .unwrap()
                        .downcast_ref::<StorageError>()
                        .unwrap(),
                ));
                error.0
            })
            .collect();
        identities.sort_unstable();
        assert_eq!(identities, [81, 82]);
        assert!(std::ptr::eq(
            outcome
                .source()
                .unwrap()
                .downcast_ref::<rca_persistence::SessionFailure>()
                .unwrap(),
            std::ptr::from_ref(&outcome.failures()[0]),
        ));
        for failure in outcome.failures() {
            let error = failure.error().downcast_ref::<StorageError>().unwrap();
            let original = outcomes[0]
                .failures()
                .iter()
                .map(|failure| failure.error().downcast_ref::<StorageError>().unwrap())
                .find(|original| original.0 == error.0)
                .unwrap();
            assert!(std::ptr::eq(error, original));
        }
    }
}

// Catches close acknowledging quiescence while a reserved registration is still
// outside the lock, then losing the actual producer debt when start returns.
#[test]
fn close_during_start_retains_late_join_and_cancels_outside_control_lock() {
    use std::time::Duration;

    // Only a deadlock guard: channel acknowledgements determine the schedule.
    const DEADLOCK_GUARD: Duration = Duration::from_secs(10);
    let runtime = DeterministicRuntime::new();
    let (state, reducer) = SharedDocument::revisioned(7, Memory::new(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let (started, started_rx) = std::sync::mpsc::channel();
    let (resume, resume_rx) = std::sync::mpsc::channel();
    let (registered, registered_rx) = std::sync::mpsc::channel();
    let (completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let reentrant = session.clone();
    let registration = std::thread::spawn(move || {
        let result = owner.observe_changes::<StorageError, _, _, _>(|_| {
            started.send(()).unwrap();
            resume_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut closing = Box::pin(reentrant.close());
                    assert!(
                        closing
                            .as_mut()
                            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                            .is_pending()
                    );
                },
                async move { join.await.map_err(|_cause| StorageError(81))? },
            )
        });
        drop(owner);
        registered.send(()).unwrap();
        result
    });
    started_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
    let mut first = Box::pin(session.close());
    assert!(
        first
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    resume.send(()).unwrap();
    registered_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
    let guard = registration.join().unwrap().unwrap();
    assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(guard.status().is_cancelled());
    runtime.run_until_stalled().unwrap();
    assert!(
        first
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    drop(first);
    let mut second = Box::pin(session.close());
    let mut third = Box::pin(session.close());
    assert!(
        second
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert!(
        third
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    completion.complete(Err(StorageError(82))).unwrap();
    for closing in [second, third] {
        let outcome = block_on(closing).unwrap_err();
        assert_eq!(outcome.failures().len(), 1);
        assert_eq!(
            outcome.failures()[0]
                .error()
                .downcast_ref::<StorageError>()
                .unwrap()
                .0,
            82
        );
    }
    assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
    block_on(runtime.run(store.shutdown())).unwrap().unwrap();
}

/// Polls a different close waiter during the first wake, then only counts.
struct RepollOnFirstWake {
    future: Mutex<Pin<Box<dyn Future<Output = ()> + Send>>>,
    notifications: std::sync::atomic::AtomicUsize,
}

impl std::task::Wake for RepollOnFirstWake {
    fn wake(self: Arc<Self>) {
        if self
            .notifications
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            let waker = Waker::from(Arc::clone(&self));
            assert!(
                self.future
                    .lock()
                    .unwrap()
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
    }
}

#[test]
fn close_forwards_a_wake_consumed_while_another_waiter_polls() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Wakes during its second close poll and completes on its third poll.
    struct WakeDuringClose {
        memory: Memory,
        polls: Arc<AtomicUsize>,
    }

    impl Backend for WakeDuringClose {
        type Error = StorageError;

        async fn load(&self) -> Result<Option<Vec<u8>>, Self::Error> {
            self.memory.load().await
        }

        async fn save(&self, bytes: Vec<u8>) -> Result<(), Self::Error> {
            self.memory.save(bytes).await
        }
    }

    impl BackendSession for WakeDuringClose {
        async fn close(&self) -> Result<(), Self::Error> {
            std::future::poll_fn(|context| match self.polls.fetch_add(1, Ordering::SeqCst) {
                0 => Poll::Pending,
                1 => {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
                _ => Poll::Ready(Ok(())),
            })
            .await
        }
    }

    let polls = Arc::new(AtomicUsize::new(0));
    let (_, document) = SharedDocument::new(
        7,
        WakeDuringClose {
            memory: Memory::new(),
            polls: Arc::clone(&polls),
        },
        Binary,
    );
    let session = document.session();
    let second_session = session.clone();
    let second = Arc::new(RepollOnFirstWake {
        future: Mutex::new(Box::pin(async move {
            second_session.close().await.unwrap();
        })),
        notifications: AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&second));
    let mut context = Context::from_waker(&waker);
    assert!(
        second
            .future
            .lock()
            .unwrap()
            .as_mut()
            .poll(&mut context)
            .is_pending()
    );
    assert_eq!(second.notifications.load(Ordering::SeqCst), 0);

    let mut first = Box::pin(session.close());
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(first);
    let notifications = second.notifications.load(Ordering::SeqCst);
    assert_eq!(polls.load(Ordering::SeqCst), 2);

    // Save the notification count before this final poll. Poll even on a broken
    // implementation so the test releases the stored waiter before it fails.
    assert!(
        second
            .future
            .lock()
            .unwrap()
            .as_mut()
            .poll(&mut context)
            .is_ready()
    );
    assert_eq!(polls.load(Ordering::SeqCst), 3);
    assert_eq!(notifications, 2, "the remaining waiter needs a fresh wake");
}

#[test]
fn close_forwards_an_admission_wake_consumed_during_another_poll() {
    admission_wake_during_close(false);
}

#[test]
fn close_releases_an_abandoned_admission_during_another_poll() {
    admission_wake_during_close(true);
}

#[expect(
    clippy::too_many_lines,
    reason = "keeps admission, reentrant wake delivery and both close waiters in one schedule"
)]
fn admission_wake_during_close(abandon: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    // Only a deadlock guard: channel acknowledgements determine the schedule.
    const DEADLOCK_GUARD: Duration = Duration::from_secs(10);
    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let (started, started_rx) = std::sync::mpsc::channel();
    let (resume, resume_rx) = std::sync::mpsc::channel();
    let (finished, finished_rx) = std::sync::mpsc::channel();
    let polls = Arc::new(AtomicUsize::new(0));
    let polling = Arc::clone(&polls);
    let first_guard = owner
        .observe_changes::<StorageError, _, _, _>(|_| {
            (
                SharedUpdate::Present(()),
                || {},
                std::future::poll_fn(move |_| {
                    if polling.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Poll::Pending;
                    }
                    resume.send(()).unwrap();
                    finished_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                    Poll::Ready(Ok(()))
                }),
            )
        })
        .unwrap();
    let physical = Arc::new(());
    let physical_released = Arc::downgrade(&physical);
    let registration = std::thread::spawn(move || {
        // Catch only the deliberately abandoned start callback. Its reservation
        // must unwind before acknowledgement. No failed producer is restarted.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            owner.observe_changes::<StorageError, _, _, _>(|_| {
                started.send(()).unwrap();
                resume_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                assert!(!abandon, "deliberately abandoned start callback");
                (SharedUpdate::Present(()), || {}, async move {
                    drop(physical);
                    Ok(())
                })
            })
        }));
        drop(owner);
        finished.send(()).unwrap();
        result
    });
    started_rx.recv_timeout(DEADLOCK_GUARD).unwrap();

    let second_session = session.clone();
    let second = Arc::new(RepollOnFirstWake {
        future: Mutex::new(Box::pin(async move {
            second_session.close().await.unwrap();
        })),
        notifications: AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&second));
    let mut context = Context::from_waker(&waker);
    assert!(
        second
            .future
            .lock()
            .unwrap()
            .as_mut()
            .poll(&mut context)
            .is_pending()
    );
    assert_eq!(second.notifications.load(Ordering::SeqCst), 0);
    assert_eq!(polls.load(Ordering::SeqCst), 1);

    let mut first = Box::pin(session.close());
    let first_poll = first.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    if abandon {
        assert!(matches!(first_poll, Poll::Ready(Ok(()))));
    } else {
        assert!(first_poll.is_pending());
    }
    drop(first);
    let registration = registration.join().unwrap();
    let guard = if abandon {
        let Err(failure) = registration else {
            panic!("the deliberately abandoned start callback must panic");
        };
        assert_eq!(
            failure.downcast_ref::<&str>(),
            Some(&"deliberately abandoned start callback")
        );
        None
    } else {
        Some(registration.unwrap().unwrap())
    };
    assert_eq!(physical_released.upgrade().is_none(), abandon);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    let notifications = second.notifications.load(Ordering::SeqCst);

    // As in the backend-wake test, finish cleanup before asserting the count
    // captured before this poll. No producer or backend event occurs in between.
    assert!(
        second
            .future
            .lock()
            .unwrap()
            .as_mut()
            .poll(&mut context)
            .is_ready()
    );
    assert!(physical_released.upgrade().is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    block_on(runtime.run(store.shutdown())).unwrap().unwrap();
    drop((first_guard, guard));
    assert_eq!(notifications, 2, "the remaining waiter needs a fresh wake");
}

// Catches publishing quiescence when a start callback transfers its actual join
// while close is polling the previous batch outside the session control lock.
#[test]
fn close_joins_a_producer_attached_while_existing_debts_are_polled() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    // Only a deadlock guard: channel acknowledgements determine the schedule.
    const DEADLOCK_GUARD: Duration = Duration::from_secs(10);
    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let cancellations = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let physical_owners = [Arc::new(()), Arc::new(())];
    let physical = physical_owners.each_ref().map(Arc::downgrade);
    let [first_physical, late_physical] = physical_owners;
    let (started, started_rx) = std::sync::mpsc::channel();
    let (resume, resume_rx) = std::sync::mpsc::channel();
    let (attached, attached_rx) = std::sync::mpsc::channel();
    let (completion, join) = controlled_future();
    let cancelling = Arc::clone(&cancellations);
    let first = owner
        .observe_changes::<StorageError, _, _, _>(|_| {
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling[0].fetch_add(1, Ordering::SeqCst);
                },
                async move {
                    resume.send(()).unwrap();
                    attached_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                    drop(first_physical);
                    Ok(())
                },
            )
        })
        .unwrap();

    std::thread::scope(|threads| {
        let cancelling = Arc::clone(&cancellations);
        let registration = threads.spawn(move || {
            let outcome = owner.observe_changes::<StorageError, _, _, _>(|_| {
                started.send(()).unwrap();
                resume_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                (
                    SharedUpdate::Present(()),
                    move || {
                        cancelling[1].fetch_add(1, Ordering::SeqCst);
                    },
                    async move {
                        let outcome = join.await.map_err(|_cause| StorageError(81))?;
                        drop(late_physical);
                        outcome
                    },
                )
            });
            attached.send(()).unwrap();
            outcome
        });
        started_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
        run_document_session_contract(&runtime, async {
            store.shutdown().await.unwrap();
        });

        let mut closing = Box::pin(session.close());
        let mut context = Context::from_waker(Waker::noop());
        let first_poll = closing.as_mut().poll(&mut context);
        assert!(registration.join().unwrap().unwrap_err().is_ended());
        assert!(first_poll.is_pending());
        assert!(first.status().is_cancelled());
        assert_eq!(
            cancellations
                .each_ref()
                .map(|count| count.load(Ordering::SeqCst)),
            [1, 1]
        );
        assert!(physical[0].upgrade().is_none());
        assert!(physical[1].upgrade().is_some());

        completion.complete(Err(StorageError(82))).unwrap();
        let Poll::Ready(Err(error)) = closing.as_mut().poll(&mut context) else {
            panic!("close must retain the newly attached producer's failure");
        };
        assert_eq!(error.failures().len(), 1);
        let cause = error.failures()[0].error();
        assert_eq!(cause.downcast_ref::<StorageError>().unwrap().0, 82);
        assert!(physical[1].upgrade().is_none());
    });
    drop(first);
    assert_eq!(
        cancellations
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst)),
        [1, 1]
    );
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed && storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
}
