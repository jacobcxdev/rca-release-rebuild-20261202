//! Checks producer admission, delivery, cancellation, and physical join obligations.

use super::*;

/// A producer return type for callbacks that rejected admission must never invoke.
type UnstartedProducer = (
    SharedUpdate<()>,
    fn(),
    std::future::Ready<Result<(), StorageError>>,
);

// Catches deferring wrong-session rejection until a producer delivery reaches the actor.
#[test]
fn mismatched_observation_rejects_delivery_but_retains_its_physical_join() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend_a = Memory::new();
    let backend_b = Memory::new();
    let (state_a, mut reducer_a) = SharedDocument::revisioned(7, backend_a.clone(), Binary);
    let (state_b, reducer_b) = SharedDocument::revisioned(23, backend_b.clone(), Binary);
    let session_a = reducer_a.session();
    let session_b = reducer_b.session();
    let reductions = Arc::new(AtomicUsize::new(0));
    let reduction_count = Arc::clone(&reductions);
    let counted = rca_core::Reduce::new(
        move |state: &mut SharedDocumentState<u32, u64>,
              action: &SharedDocumentAction<u32, u64>,
              context| {
            reduction_count.fetch_add(1, Ordering::SeqCst);
            reducer_a.reduce(state, action, context)
        },
    );
    let store_a = Store::new(state_a, counted, runtime.runtime());
    let store_b = Store::new(state_b, reducer_b, runtime.runtime());
    let owner_a = document_owner(&store_a, session_a);
    let owner_b = document_owner(&store_b, session_b.clone());
    let mismatched = document_owner(&store_a, session_b);
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut starts = 0;
    let mut endpoint = None;
    let guard = mismatched
        .observe_changes::<StorageError, _, _, _>(|producer| {
            starts += 1;
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cause| StorageError(94))? },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();
    assert_eq!(starts, 1);
    assert!(guard.status().is_pending());
    assert_eq!(reductions.load(Ordering::SeqCst), 0);
    assert_eq!(cancellations.load(Ordering::SeqCst), 0);

    run_document_session_contract(&runtime, async {
        runtime.run_until_stalled().unwrap();
        let status = guard.status();
        let error = status.error().unwrap();
        assert!(error.is_session());
        assert!(!status.is_cancelled());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        // ExternalLoad also rejects mismatches; only one reduction proves admission did it.
        assert_eq!(reductions.load(Ordering::SeqCst), 1);
        assert!(endpoint.publish(SharedUpdate::Present(())).is_err());
        for (store, expected) in [(&store_a, 7), (&store_b, 23)] {
            assert_eq!(
                store
                    .read(|state| (*state.value(), state.revision()))
                    .await
                    .unwrap(),
                (expected, 0)
            );
        }
        for backend in [&backend_a, &backend_b] {
            let state = backend.state.lock().unwrap();
            assert_eq!(
                (state.revisioned_load_calls, state.revisioned_save_calls),
                (0, 0)
            );
            assert!(state.loads.is_empty() && state.saves.is_empty());
            assert!(state.bytes.is_none());
            assert!(!state.closed);
        }
        // This owner pairs A's route with B's session; only rightful owners may close.
        drop(mismatched);
        owner_a.close().await.unwrap();
        let closed = {
            let mut closing = Box::pin(owner_b.close());
            let mut context = Context::from_waker(Waker::noop());
            assert!(closing.as_mut().poll(&mut context).is_pending());
            runtime.run_until_stalled().unwrap();
            assert!(closing.as_mut().poll(&mut context).is_pending());
            assert!(backend_b.state.lock().unwrap().closed);
            join_completion.complete(Ok(())).unwrap();
            closing.as_mut().poll(&mut context)
        };
        assert!(matches!(closed, Poll::Ready(Ok(()))));
        assert!(guard.status().error().unwrap().is_session());
        drop((guard, endpoint));
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        store_a.shutdown().await.unwrap();
        store_b.shutdown().await.unwrap();
    });
}

// Catches treating a superseded producer load as terminal, accepting its stale
// completion, or forgetting physical work when the producer later drains.
#[test]
fn superseded_producer_load_continues_observing_and_retains_physical_join() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut endpoint = None;
    let subscription = owner
        .observe_changes::<StorageError, _, _, _>(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cause| StorageError(71))? },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();
    block_on(runtime.run(async {
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        assert!(subscription.status().is_active());

        // The explicit reload replaces the producer's pending reply with Superseded.
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 2);
        backend.complete(1, Ok(present(2, 10)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 10);
        assert!(subscription.status().is_active());
        assert!(subscription.status().error().is_none());

        endpoint.publish(SharedUpdate::Present(())).unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 2);
        backend.complete(1, Ok(present(3, 11)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.backend_revision().copied()))
                .await
                .unwrap(),
            (11, Some(3))
        );
        assert!(subscription.status().is_active());
        assert!(subscription.status().error().is_none());
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 0);

        // While the session is open, even a newer revision cannot authorise the old attempt.
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(99, 99)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.backend_revision().copied()))
                .await
                .unwrap(),
            (11, Some(3))
        );
        assert!(subscription.status().is_active());
        assert!(subscription.status().error().is_none());

        assert!(endpoint.finish());
        runtime.run_until_stalled().unwrap();
        assert!(!subscription.status().is_active());
        assert!(!subscription.status().is_cancelled());
        assert!(subscription.status().error().is_none());
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(backend.state.lock().unwrap().loads.is_empty());
        join_completion.complete(Ok(())).unwrap();
        closing.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (3, 0)
    );
}

// Catches reporting producer termination before its bounded latest observation
// commits, swallowing the typed terminal cause, or losing join debt with a waiter.
#[test]
fn external_producer_drains_latest_then_reports_failure_and_retains_physical_join() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut endpoint = None;
    let subscription = owner
        .observe_changes(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cause| StorageError(71))? },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();
    block_on(runtime.run(async {
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        assert!(subscription.status().is_active());
        for _ in 0..1000 {
            endpoint.publish(SharedUpdate::Present(())).unwrap();
        }
        assert!(endpoint.fail(StorageError(72)));
        backend.complete(0, Ok(present(1, 10)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        assert!(subscription.status().error().is_none());
        backend.complete(0, Ok(present(2, 11)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 11);
        assert_eq!(
            subscription
                .status()
                .error()
                .unwrap()
                .error()
                .unwrap()
                .downcast_ref::<StorageError>()
                .unwrap()
                .0,
            72
        );
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(
            resumed
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        join_completion.complete(Err(StorageError(73))).unwrap();
        assert_eq!(
            resumed.await.unwrap_err().failures()[0]
                .error()
                .downcast_ref::<StorageError>()
                .unwrap()
                .0,
            73
        );
        assert!(
            owner
                .observe_changes::<StorageError, _, _, _>(|_| -> UnstartedProducer {
                    panic!("closed session must not start work")
                })
                .unwrap_err()
                .is_session()
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches cancellation authorising a load already in flight, or conflating a
// producer's drained normal terminal state with cancellation/failure.
#[test]
fn final_producer_guard_drop_fences_inflight_value_and_normal_drain_is_distinct() {
    for cancel in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let owner = document_owner(&store, session);
        let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cancelling = Arc::clone(&cancellations);
        let guard = owner
            .observe_changes::<StorageError, _, _, _>(|producer| {
                assert!(producer.finish());
                (
                    SharedUpdate::Present(()),
                    move || {
                        cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    },
                    std::future::ready(Ok(())),
                )
            })
            .unwrap();
        block_on(runtime.run(async {
            runtime.run_until_stalled().unwrap();
            assert!(guard.status().is_active());
            let alias = guard.clone();
            drop(guard);
            assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 0);
            let retained = if cancel {
                drop(alias);
                None
            } else {
                Some(alias)
            };
            backend.complete(0, Ok(present(2, 99)));
            runtime.run_until_stalled().unwrap();
            if let Some(guard) = retained {
                assert!(guard.status().is_finished());
                assert!(!guard.status().is_cancelled());
                assert!(guard.status().error().is_none());
                assert_eq!(store.read(|state| *state.value()).await.unwrap(), 99);
            } else {
                assert_eq!(
                    store
                        .read(|state| (*state.value(), state.is_loading()))
                        .await
                        .unwrap(),
                    (7, false)
                );
            }
            assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
            owner.close().await.unwrap();
            store.shutdown().await.unwrap();
        }))
        .unwrap();
    }
}

#[test]
fn full_mailbox_rejects_registration_but_keeps_its_actual_join_debt() {
    let runtime = DeterministicRuntime::new();
    let (state, reducer) = SharedDocument::revisioned(7, Memory::new(), Binary);
    let session = reducer.session();
    let store = Store::builder(state, reducer, runtime.runtime())
        .mailbox_capacity(1)
        .build()
        .unwrap();
    let owner = document_owner(&store, session.clone());
    let _ = store.try_send(SharedDocumentAction::cancel_load()).unwrap();
    let (completion, join) = controlled_future();
    let cancelled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancelled);
    let error = owner
        .observe_changes::<StorageError, _, _, _>(|_| {
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cause| StorageError(92))? },
            )
        })
        .unwrap_err();
    assert!(error.is_full());
    assert_eq!(cancelled.load(std::sync::atomic::Ordering::SeqCst), 1);
    let mut close = Box::pin(session.close());
    assert!(
        close
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    completion.complete(Err(StorageError(93))).unwrap();
    assert_eq!(
        block_on(close).unwrap_err().failures()[0]
            .error()
            .downcast_ref::<StorageError>()
            .unwrap()
            .0,
        93
    );
    block_on(runtime.run(store.shutdown())).unwrap().unwrap();
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps snapshot supersession, continued producer delivery, stale completion and physical join in one schedule"
)]
fn document_admission_snapshot_supersedes_key_load_without_retiring_producer() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let key = owner.key(SharedKeyIdentity::new::<Binary>("snapshot-wins", "binary"));
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);

    block_on(runtime.run(async {
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        let mut endpoint = None;
        let guard = owner
            .observe_snapshots::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(BackendSnapshot {
                        revision: Some(2),
                        bytes: Some(10_u32.to_le_bytes().to_vec()),
                    }),
                    move || {
                        cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    },
                    async move { join.await.map_err(|_cause| StorageError(71))? },
                )
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        let error = load.await.unwrap_err();
        assert!(error.is_superseded());
        assert!(!error.is_cancelled());
        assert!(error.error().is_none());
        assert!(error.source().is_none());
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.backend_revision().copied(),
                    state.is_loading()
                ))
                .await
                .unwrap(),
            (10, Some(2), false)
        );
        assert!(guard.status().is_active());
        assert!(guard.status().error().is_none());

        let endpoint = endpoint.unwrap();
        endpoint
            .publish(SharedUpdate::Present(BackendSnapshot {
                revision: Some(3),
                bytes: Some(11_u32.to_le_bytes().to_vec()),
            }))
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.backend_revision().copied()))
                .await
                .unwrap(),
            (11, Some(3))
        );
        assert!(guard.status().is_active());
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 1);

        // The original physical operation still accepts completion while the session is open.
        backend
            .state
            .lock()
            .unwrap()
            .loads
            .pop_front()
            .unwrap()
            .complete(Ok(present(99, 99)))
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.backend_revision().copied(),
                    state.is_loading()
                ))
                .await
                .unwrap(),
            (11, 0, Some(0), Some(3), false)
        );
        assert!(guard.status().is_active());
        assert!(guard.status().error().is_none());
        assert!(endpoint.finish());
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_finished());
        assert!(!guard.status().is_cancelled());
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);

        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(
            resumed
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        join_completion.complete(Ok(())).unwrap();
        resumed.await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 0)
    );
    assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn document_admission_dropped_load_does_not_start_io_before_reduction() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::builder(state, reducer, runtime.runtime())
        .mailbox_capacity(1)
        .build()
        .unwrap();
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "dropped-before-reduction",
        "binary",
    ));
    let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
    assert!(
        load.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let full = store
        .try_send(SharedDocumentAction::cancel_load())
        .unwrap_err();
    assert!(full.is_full());
    drop(full.into_action());
    // The actor has not run; the full mailbox also prevents the best-effort cancel command.
    drop(load);
    runtime.run_until_stalled().unwrap();
    assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 0);
    assert!(backend.state.lock().unwrap().loads.is_empty());

    block_on(runtime.run(async {
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.is_loading()
                ))
                .await
                .unwrap(),
            (7, 0, None, false)
        );
        let mut fresh = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            fresh
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(fresh.await.unwrap(), Some(9));
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.backend_revision().copied(),
                    state.is_loading()
                ))
                .await
                .unwrap(),
            (9, Some(2), false)
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 0)
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps post-abort load rejection and admitted producer cancellation distinct from physical join"
)]
fn document_admission_after_abort_rejects_load_and_preserves_producer_join() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let key = owner.key(SharedKeyIdentity::new::<Binary>("after-abort", "binary"));
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);

    block_on(runtime.run(async {
        store
            .send(SharedDocumentAction::abort())
            .await
            .unwrap()
            .finish()
            .await;
        assert!(!backend.state.lock().unwrap().closed);
        let error = key
            .load(SharedLoadContext::UserInitiated)
            .await
            .unwrap_err();
        assert!(error.is_session());
        assert!(!error.is_cancelled());
        assert!(!error.is_ended());
        assert_eq!(
            error.to_string().lines().next(),
            Some("document key Closed failed")
        );
        assert!(error.error().is_none());
        assert!(error.source().is_none());
        let mut endpoint = None;
        let guard = owner
            .observe_changes::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(()),
                    move || {
                        cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    },
                    async move { join.await.map_err(|_cause| StorageError(71))? },
                )
            })
            .unwrap();
        assert!(guard.status().is_pending());
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_cancelled());
        assert!(guard.status().error().is_none());
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            endpoint
                .unwrap()
                .publish(SharedUpdate::Present(()))
                .is_err()
        );
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.is_loading(),
                    state.document().is_aborted()
                ))
                .await
                .unwrap(),
            (7, 0, None, false, true)
        );
        assert!(!backend.state.lock().unwrap().closed);
        assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 0);
        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(
            resumed
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        join_completion.complete(Ok(())).unwrap();
        resumed.await.unwrap();
        assert!(guard.status().is_cancelled());
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
    assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// Catches admitting queued producer I/O after its registration or session lost
// authority. Neither logical cancellation nor rejection satisfies the real join.
#[test]
fn queued_producer_load_rechecks_revoked_authority() {
    for close_session in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let gate = rca_core::testing::AssertionGate::new();
        let store = Store::builder(state, reducer, runtime.runtime())
            .assertion_gate(gate.clone())
            .build()
            .unwrap();
        let owner = document_owner(&store, session.clone());
        let (join_completion, join) = controlled_future();
        let guard = owner
            .observe_changes::<StorageError, _, _, _>(|_producer| {
                (SharedUpdate::Present(()), || {}, async move {
                    join.await.map_err(|_cause| StorageError(71))?
                })
            })
            .unwrap();
        block_on(runtime.run(async {
            runtime.run_until_stalled().unwrap();
            assert!(guard.status().is_active());
            assert!(gate.has_pending());
            assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 0);
            let mut closing = Box::pin(session.close());
            if close_session {
                assert!(
                    closing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            } else {
                guard.cancel();
            }
            assert!(guard.status().is_cancelled());
            assert!(gate.release_pending());
            runtime.run_until_stalled().unwrap();
            // The rejected load delivers the producer's terminal action next.
            assert!(gate.release_pending());
            runtime.run_until_stalled().unwrap();
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.is_loading(),
                        state.backend_revision().copied()
                    ))
                    .await
                    .unwrap(),
                (7, false, None)
            );
            assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 0);
            assert!(guard.status().is_cancelled());
            assert!(guard.status().error().is_none());
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            join_completion.complete(Ok(())).unwrap();
            closing.await.unwrap();
            store.shutdown().await.unwrap();
        }))
        .unwrap();
    }
}

// Catches is_loading ignoring producer authority while physical I/O is still
// pending, or session close treating cancellation as physical completion.
#[test]
fn pending_producer_load_reports_revocation_before_physical_completion() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let (join_completion, join) = controlled_future();
    let guard = owner
        .observe_changes::<StorageError, _, _, _>(|_producer| {
            (SharedUpdate::Present(()), || {}, async move {
                join.await.map_err(|_cause| StorageError(71))?
            })
        })
        .unwrap();
    block_on(runtime.run(async {
        runtime.run_until_stalled().unwrap();
        assert!(store.read(SharedDocumentState::is_loading).await.unwrap());
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        guard.cancel();
        assert!(!store.read(SharedDocumentState::is_loading).await.unwrap());
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        backend.complete(0, Ok(present(99, 99)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.is_loading(),
                    state.backend_revision().copied()
                ))
                .await
                .unwrap(),
            (7, false, None)
        );
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        join_completion.complete(Ok(())).unwrap();
        closing.await.unwrap();
        assert!(guard.status().is_cancelled());
        assert_eq!(backend.state.lock().unwrap().revisioned_load_calls, 1);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Rejected actor delivery must not masquerade as drainage or physical quiescence.
#[test]
fn rejected_producer_delivery_reports_ended_and_retains_physical_join() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for reject_terminal in [false, true] {
        let runtime = DeterministicRuntime::with_step_budget(64);
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let gate = rca_core::testing::AssertionGate::new();
        let store = Store::builder(state, reducer, runtime.runtime())
            .assertion_gate(gate.clone())
            .build()
            .unwrap();
        let owner = document_owner(&store, session);
        let (join_completion, join) = controlled_future();
        let cancellations = Arc::new(AtomicUsize::new(0));
        let cancelling = Arc::clone(&cancellations);
        let mut endpoint = None;
        let guard = owner
            .observe_snapshots::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(BackendSnapshot {
                        revision: Some(1),
                        bytes: Some(8_u32.to_le_bytes().to_vec()),
                    }),
                    move || {
                        cancelling.fetch_add(1, Ordering::SeqCst);
                    },
                    async move { join.await.map_err(|_cancelled| StorageError(83))? },
                )
            })
            .unwrap();
        let endpoint = endpoint.unwrap();

        run_document_session_contract(&runtime, async {
            runtime.run_until_stalled().unwrap();
            assert!(guard.status().is_active());
            assert!(gate.has_pending());
            if reject_terminal {
                assert!(gate.release_pending());
                runtime.run_until_stalled().unwrap();
                assert!(!gate.has_pending());
                assert!(guard.status().is_active());
                assert_eq!(cancellations.load(Ordering::SeqCst), 0);
                assert!(endpoint.finish());
                runtime.run_until_stalled().unwrap();
                assert!(gate.has_pending());
            }
            assert!(gate.skip_pending());
            runtime.run_until_stalled().unwrap();
            assert!(!gate.has_pending());
            let status = guard.status();
            assert!(status.error().unwrap().is_ended());
            assert!(!status.is_active() && !status.is_finished());
            assert!(!status.is_cancelled());
            assert_eq!(cancellations.load(Ordering::SeqCst), 1);
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.is_loading(),
                        state.backend_revision().copied()
                    ))
                    .await
                    .unwrap(),
                if reject_terminal {
                    (8, false, Some(1))
                } else {
                    (7, false, None)
                }
            );

            let mut closing = Box::pin(owner.close());
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(backend.state.lock().unwrap().closed);
            join_completion.complete(Ok(())).unwrap();
            closing.await.unwrap();
            assert!(guard.status().error().unwrap().is_ended());
            assert_eq!(cancellations.load(Ordering::SeqCst), 1);
            store.shutdown().await.unwrap();
        });
        let storage = backend.state.lock().unwrap();
        assert!(storage.loads.is_empty() && storage.saves.is_empty());
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (0, 0)
        );
    }
}

mod teardown_host {
    //! Lets tests select task polling order and close admission before discarding work.

    use super::{Arc, Mutex, Poll, VecDeque, fmt};
    use rca_core::{MonotonicInstant, RuntimeDriver, RuntimeFuture};

    // Like document.rs's Stepped host, but explicitly closes admission before
    // discarding accepted work, as required by the public driver contract.
    #[derive(Default)]
    struct HostState {
        /// Rejects later spawns once the test starts teardown.
        tearing_down: bool,
        /// Retains accepted tasks until the test takes each one for manual polling.
        tasks: VecDeque<RuntimeFuture>,
    }
    /// Shares explicit task admission without an executor or advancing clock.
    ///
    /// Tests own every task they take. Future clock deadlines remain pending.
    #[derive(Clone, Default)]
    pub(super) struct Host(Arc<Mutex<HostState>>);
    impl fmt::Debug for Host {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Host(..)")
        }
    }
    impl RuntimeDriver for Host {
        fn spawn(&self, task: RuntimeFuture) {
            let mut state = self.0.lock().unwrap();
            if state.tearing_down {
                drop(state);
                drop(task);
            } else {
                state.tasks.push_back(task);
            }
        }
        fn now(&self) -> MonotonicInstant {
            MonotonicInstant::ZERO
        }
        fn sleep_until(&self, deadline: MonotonicInstant) -> RuntimeFuture {
            if deadline <= MonotonicInstant::ZERO {
                Box::pin(async {})
            } else {
                Box::pin(std::future::pending())
            }
        }
        fn yield_now(&self) -> RuntimeFuture {
            let mut yielded = false;
            Box::pin(std::future::poll_fn(move |context| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            }))
        }
    }
    impl Host {
        /// Transfers the next accepted task to the test that will poll or drop it.
        pub(super) fn take_task(&self) -> RuntimeFuture {
            self.0.lock().unwrap().tasks.pop_front().unwrap()
        }
        /// Closes admission after the test has taken every accepted task.
        pub(super) fn begin_teardown(&self) {
            let mut state = self.0.lock().unwrap();
            assert!(!state.tearing_down);
            assert!(state.tasks.is_empty());
            state.tearing_down = true;
        }
    }
}

// Losing a committed reply during host teardown must not invent producer success.
#[test]
fn producer_reply_loss_after_commit_reports_ended_and_retains_physical_join() {
    use rca_core::Runtime;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use teardown_host::Host;

    for lose_reply in [false, true] {
        let host = Host::default();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, Runtime::new(host.clone()));
        let mut actor = host.take_task();
        let owner = document_owner(&store, session);
        let (join_completion, join) = controlled_future();
        let cancellations = Arc::new(AtomicUsize::new(0));
        let cancelling = Arc::clone(&cancellations);
        let mut endpoint = None;
        let guard = owner
            .observe_snapshots::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(BackendSnapshot {
                        revision: Some(1),
                        bytes: Some(8_u32.to_le_bytes().to_vec()),
                    }),
                    move || {
                        cancelling.fetch_add(1, Ordering::SeqCst);
                    },
                    async move { join.await.map_err(|_cancelled| StorageError(84))? },
                )
            })
            .unwrap();
        let endpoint = endpoint.unwrap();
        let mut context = Context::from_waker(Waker::noop());

        assert!(actor.as_mut().poll(&mut context).is_pending());
        let mut observer = host.take_task();
        assert!(observer.as_mut().poll(&mut context).is_pending());
        assert!(actor.as_mut().poll(&mut context).is_pending());
        let mut reply = host.take_task();
        // The send acknowledgement is ready, but the separate value reply has
        // never been polled. The observer now waits for that value reply.
        assert!(observer.as_mut().poll(&mut context).is_pending());
        let mut read = Box::pin(store.read(|state| {
            (
                *state.value(),
                state.is_loading(),
                state.backend_revision().copied(),
            )
        }));
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert!(actor.as_mut().poll(&mut context).is_pending());
        let Poll::Ready(Ok(value)) = read.as_mut().poll(&mut context) else {
            panic!("the committed snapshot must be readable before its reply runs");
        };
        assert_eq!(value, (8, false, Some(1)));
        drop(read);
        assert!(guard.status().is_active());
        assert_eq!(cancellations.load(Ordering::SeqCst), 0);

        if lose_reply {
            host.begin_teardown();
            drop(reply);
            // Teardown may poll retained tasks in this order. Do not poll the
            // actor first: task-loss shutdown would cancel the observer instead.
            assert!(observer.as_mut().poll(&mut context).is_ready());
            let status = guard.status();
            assert!(status.error().unwrap().is_ended());
            assert!(!status.is_active() && !status.is_finished());
            assert!(!status.is_cancelled());
            assert_eq!(cancellations.load(Ordering::SeqCst), 1);
            assert!(!endpoint.finish());
        } else {
            assert!(reply.as_mut().poll(&mut context).is_ready());
            drop(reply);
            assert!(observer.as_mut().poll(&mut context).is_pending());
            assert!(guard.status().is_active());
            assert!(guard.status().error().is_none());
            assert_eq!(cancellations.load(Ordering::SeqCst), 0);
            host.begin_teardown();
        }
        drop(observer);
        drop(actor);
        assert!(store.is_closed());

        let mut closing = Box::pin(owner.close());
        assert!(closing.as_mut().poll(&mut context).is_pending());
        assert!(backend.state.lock().unwrap().closed);
        assert!(closing.as_mut().poll(&mut context).is_pending());
        join_completion.complete(Ok(())).unwrap();
        assert!(matches!(
            closing.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));
        assert!(guard.status().error().unwrap().is_ended());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        let storage = backend.state.lock().unwrap();
        assert!(storage.loads.is_empty() && storage.saves.is_empty());
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (0, 0)
        );
    }
}

// Cancelling queued observation admission must not launch delivery or discharge join debt.
#[test]
fn cancelling_before_observe_commit_preserves_unstarted_delivery_and_physical_join() {
    use rca_core::Runtime;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use teardown_host::Host;

    let host = Host::default();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, Runtime::new(host.clone()));
    let mut actor = host.take_task();
    let owner = document_owner(&store, session);
    let (join_completion, join) = controlled_future();
    let join_owner = Arc::new(());
    let weak_join = Arc::downgrade(&join_owner);
    let cancellations = Arc::new(AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut endpoint = None;
    let guard = owner
        .observe_changes::<StorageError, _, _, _>(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, Ordering::SeqCst);
                },
                async move {
                    let result = join.await.map_err(|_cancelled| StorageError(85))?;
                    drop(join_owner);
                    result
                },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();
    assert!(guard.status().is_pending());
    // No actor or delivery future has been polled before this public cancellation.
    guard.cancel();
    assert!(guard.status().is_cancelled());
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
    assert!(weak_join.upgrade().is_some());

    let mut context = Context::from_waker(Waker::noop());
    assert!(actor.as_mut().poll(&mut context).is_pending());
    let status = guard.status();
    assert!(status.is_cancelled());
    assert!(!status.is_active() && !status.is_finished());
    assert!(status.error().is_none());
    assert!(matches!(
        endpoint.publish(SharedUpdate::Present(())),
        Err(SharedUpdate::Present(()))
    ));
    assert!(!endpoint.finish());
    let mut read = Box::pin(store.read(|state| {
        (
            *state.value(),
            state.is_loading(),
            state.backend_revision().copied(),
        )
    }));
    assert!(read.as_mut().poll(&mut context).is_pending());
    assert!(actor.as_mut().poll(&mut context).is_pending());
    assert!(matches!(
        read.as_mut().poll(&mut context),
        Poll::Ready(Ok((7, false, None)))
    ));
    drop(read);

    let mut closing = Box::pin(owner.close());
    assert!(closing.as_mut().poll(&mut context).is_pending());
    assert!(actor.as_mut().poll(&mut context).is_pending());
    assert!(closing.as_mut().poll(&mut context).is_pending());
    assert!(backend.state.lock().unwrap().closed);
    assert!(weak_join.upgrade().is_some());
    assert!(closing.as_mut().poll(&mut context).is_pending());
    join_completion.complete(Ok(())).unwrap();
    assert!(matches!(
        closing.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    drop(closing);
    assert!(weak_join.upgrade().is_none());
    guard.cancel();
    assert!(guard.status().is_cancelled());
    assert!(guard.status().error().is_none());
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);

    let mut shutdown = Box::pin(store.shutdown());
    assert!(shutdown.as_mut().poll(&mut context).is_pending());
    assert!(actor.as_mut().poll(&mut context).is_ready());
    assert!(matches!(
        shutdown.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    drop(shutdown);
    // This existing host check requires its task queue to be empty. The actor
    // was its only extracted task: even a dormant delivery launch fails this.
    host.begin_teardown();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
    assert!(storage.bytes.is_none());
}

// Idle delivery cancellation must preserve its terminal status and physical join debt.
#[test]
fn cancelling_an_idle_producer_preserves_cancellation_until_physical_join() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut endpoint = None;
    let guard = owner
        .observe_changes::<StorageError, _, _, _>(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cancelled| StorageError(81))? },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();

    run_document_session_contract(&runtime, async {
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 8)));
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_active());
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        assert!(backend.state.lock().unwrap().loads.is_empty());

        guard.cancel();
        runtime.run_until_stalled().unwrap();
        let status = guard.status();
        assert!(status.is_cancelled());
        assert!(status.error().is_none());
        assert!(!status.is_finished());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        assert!(matches!(
            endpoint.publish(SharedUpdate::Present(())),
            Err(SharedUpdate::Present(()))
        ));
        assert!(!endpoint.finish());

        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(backend.state.lock().unwrap().closed);
        join_completion.complete(Ok(())).unwrap();
        closing.await.unwrap();
        guard.cancel();
        assert!(guard.status().is_cancelled());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 0)
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps observation cancellation, stale read completion and both physical joins in one schedule"
)]
fn cancelling_an_observation_load_reports_cancelled_and_retains_physical_joins() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let physical = Arc::new(());
    let physical_released = Arc::downgrade(&physical);
    let mut endpoint = None;
    let guard = owner
        .observe_changes::<StorageError, _, _, _>(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(()),
                move || {
                    cancelling.fetch_add(1, Ordering::SeqCst);
                },
                async move {
                    let result = join.await.map_err(|_cancelled| StorageError(81))?;
                    drop(physical);
                    result
                },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();

    run_document_session_contract(&runtime, async {
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_active());
        assert!(store.read(SharedDocumentState::is_loading).await.unwrap());
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        assert_eq!(cancellations.load(Ordering::SeqCst), 0);

        // Cancel the observation's pending document load, not its registration.
        // Its Cancelled reply must travel through the producer terminal action.
        store
            .send(SharedDocumentAction::cancel_load())
            .await
            .unwrap()
            .finish()
            .await;
        runtime.run_until_stalled().unwrap();
        let status = guard.status();
        assert!(status.is_cancelled());
        assert!(!status.is_finished());
        assert!(status.error().is_none());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        assert!(physical_released.upgrade().is_some());
        assert!(endpoint.publish(SharedUpdate::Present(())).is_err());
        assert!(!endpoint.finish());
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.is_loading()
                ))
                .await
                .unwrap(),
            (7, 0, None, false)
        );

        let mut closing = Box::pin(owner.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(backend.state.lock().unwrap().closed);
        // Logical cancellation neither rolls back the old read nor joins it.
        backend.complete(0, Ok(present(2, 99)));
        assert!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(physical_released.upgrade().is_some());
        join_completion.complete(Ok(())).unwrap();
        closing.await.unwrap();
        assert!(physical_released.upgrade().is_none());
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);
        assert!(guard.status().is_cancelled());
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed && storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 0)
    );
}
