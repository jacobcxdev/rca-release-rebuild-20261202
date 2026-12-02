//! Checks load authority when results complete out of order or callers cancel.

use super::*;

// Catches an older load clearing loading or overwriting a newer completion/error.
#[test]
fn both_completion_orders_obey_latest_started_load_authority() {
    for newest_first in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            if newest_first {
                backend.complete(1, Ok(present(3, 30)));
                runtime.run_until_stalled().unwrap();
                assert_eq!(
                    store
                        .read(|state| (*state.value(), state.is_loading()))
                        .await
                        .unwrap(),
                    (30, false)
                );
                backend.complete(0, Err(StorageError(91)));
            } else {
                backend.complete(0, Ok(present(2, 20)));
                runtime.run_until_stalled().unwrap();
                assert_eq!(
                    store
                        .read(|state| (*state.value(), state.is_loading()))
                        .await
                        .unwrap(),
                    (7, true)
                );
                backend.complete(0, Ok(present(3, 30)));
            }
            runtime.run_until_stalled().unwrap();
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.is_loading(),
                        state.load_error().is_none()
                    ))
                    .await
                    .unwrap(),
                (30, false, true)
            );
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        runtime.run_until_stalled().unwrap();
        block_on(backend.close()).unwrap();
    }
}

// Catches a late success resurrecting cancelled data, or absence resetting to seed.
#[test]
fn latest_cancel_and_absence_retain_current_value_without_fabricated_persistence() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let _ = store
            .send(SharedDocumentAction::cancel_load())
            .await
            .unwrap();
        backend.complete(0, Ok(present(2, 20)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.is_loading(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (7, false, None)
        );
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(
            0,
            Ok(BackendSnapshot {
                revision: 3,
                bytes: None,
            }),
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.is_loading(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (7, false, None)
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    runtime.run_until_stalled().unwrap();
    block_on(backend.close()).unwrap();
}

// Catches clearing an error only on completion instead of the newest load start.
#[test]
fn load_start_clears_prior_typed_error_but_retains_value() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Err(StorageError(91)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| state
                    .load_error()
                    .unwrap()
                    .error()
                    .downcast_ref::<StorageError>()
                    .unwrap()
                    .0)
                .await
                .unwrap(),
            91
        );
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.is_loading(),
                    state.load_error().is_none()
                ))
                .await
                .unwrap(),
            (7, true, true)
        );
        backend.complete(0, Ok(present(2, 20)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.is_loading()))
                .await
                .unwrap(),
            (20, false)
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    runtime.run_until_stalled().unwrap();
    block_on(backend.close()).unwrap();
}

// Catches a cache load reply held by its caller overwriting a more recent actor
// subscription delivery. Both observations use the real typed Document bridge.
#[test]
fn later_actor_publication_supersedes_an_unconsumed_cache_reload_reply() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        |value: &u32| *value,
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "cache-commit-order",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut initial = Box::pin(cache.shared(key.clone(), || 0));
        assert!(
            initial
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let shared = initial.await.unwrap();
        runtime.run_until_stalled().unwrap();
        let mut old = Box::pin(cache.reload(&shared, &key));
        assert!(
            old.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        // Keep the completed old reply unconsumed while a newer actor load
        // and its actual cache subscription publication both commit.
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 8)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(shared.read(|value| *value).unwrap(), 8);
        old.await.unwrap();
        assert_eq!(shared.read(|value| *value).unwrap(), 8);
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Logical cancellation and abort must reply without joining physical I/O.
#[test]
fn cancelled_or_aborted_live_key_load_replies_without_publishing_late_completion() {
    for abort in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let owner = document_owner(&store, session.clone());
        let key = owner.key(SharedKeyIdentity::new::<Binary>(
            "cancelled-live-load",
            "binary",
        ));
        block_on(runtime.run(async {
            let context = || Context::from_waker(Waker::noop());
            let assert_unchanged_state = move |state: &SharedDocumentState<u32, u64>| {
                assert_eq!(*state.value(), 7);
                assert_eq!(state.revision(), 0);
                assert_eq!(state.acknowledged_revision(), None);
                assert!(state.backend_revision().is_none());
                assert!(!state.is_loading());
                assert!(state.load_error().is_none());
                assert!(state.document().failure().is_none());
                assert!(state.conflict().is_none());
                assert_eq!(state.document().pending_barrier_count(), 0);
                assert_eq!(state.document().is_aborted(), abort);
            };
            let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
            assert!(load.as_mut().poll(&mut context()).is_pending());
            runtime.run_until_stalled().unwrap();
            assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
            assert!(store.read(SharedDocumentState::is_loading).await.unwrap());
            store
                .send(if abort {
                    SharedDocumentAction::abort()
                } else {
                    SharedDocumentAction::cancel_load()
                })
                .await
                .unwrap()
                .finish()
                .await;
            runtime.run_until_stalled().unwrap();
            runtime.run_until_stalled().unwrap();
            let error = load.await.unwrap_err();
            assert!(error.is_cancelled());
            assert!(!error.is_superseded());
            assert!(!error.is_session());
            assert!(!error.is_ended());
            assert!(!error.is_full());
            assert!(!error.is_conflict());
            assert!(!error.is_shared_access());
            assert!(error.error().is_none());
            assert!(error.source().is_none());
            store.read(assert_unchanged_state).await.unwrap();
            let mut closing = Box::pin(session.close());
            assert!(closing.as_mut().poll(&mut context()).is_pending());
            assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
            assert!(backend.state.lock().unwrap().saves.is_empty());
            backend.complete(0, Ok(present(2, 99)));
            closing.await.unwrap();
            runtime.run_until_stalled().unwrap();
            runtime.run_until_stalled().unwrap();
            store.read(assert_unchanged_state).await.unwrap();
            owner.close().await.unwrap();
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        let storage = backend.state.lock().unwrap();
        assert!(storage.closed);
        assert!(storage.loads.is_empty());
        assert!(storage.saves.is_empty());
        assert_eq!(storage.revision, 1);
        assert!(storage.bytes.is_none());
    }
}

// Catches an unconsumed superseded reply revoking the replacement load.
#[test]
fn dropping_superseded_key_load_does_not_cancel_current_load() {
    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "superseded-cancellation",
        "binary",
    ));
    run_document_session_contract(&runtime, async {
        let context = || Context::from_waker(Waker::noop());
        let mut first = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(first.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);

        let mut second = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(second.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 2);

        // Leave the superseded reply unconsumed so Drop sends its old token.
        drop(first);
        runtime.run_until_stalled().unwrap();
        assert!(second.as_mut().poll(&mut context()).is_pending());
        assert_eq!(
            store
                .read(|state| (*state.value(), state.revision(), state.is_loading()))
                .await
                .unwrap(),
            (7, 0, true)
        );

        backend.complete(1, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert!(matches!(
            second.as_mut().poll(&mut context()),
            Poll::Ready(Ok(Some(9)))
        ));
        drop(second);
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
            (9, 0, Some(0), Some(2), false)
        );

        let mut closing = Box::pin(owner.close());
        assert!(closing.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert!(closing.as_mut().poll(&mut context()).is_pending());
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);

        backend.complete(0, Ok(present(99, 99)));
        runtime.run_until_stalled().unwrap();
        assert!(matches!(
            closing.as_mut().poll(&mut context()),
            Poll::Ready(Ok(()))
        ));
        drop(closing);
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
        assert_eq!(
            {
                let storage = backend.state.lock().unwrap();
                assert!(storage.closed);
                assert!(storage.loads.is_empty());
                assert!(storage.saves.is_empty());
                (storage.revisioned_load_calls, storage.revisioned_save_calls)
            },
            (2, 0)
        );
        store.shutdown().await.unwrap();
    });
}

// Catches publishing a prepared value after a reentrant close fenced its session.
#[test]
fn close_during_capture_fences_publication_without_replacing_cached_value() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let closer = document_owner(&store, session.clone());
    let closing_captures = Arc::new(AtomicUsize::new(0));
    let captured = Arc::clone(&closing_captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            if *value == 8 {
                assert_eq!(captured.fetch_add(1, Ordering::SeqCst), 0);
                let mut closing = Box::pin(closer.close());
                assert!(
                    closing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "close-during-capture",
        "binary",
    ));
    run_document_session_contract(&runtime, async {
        let cache = SharedKeyCache::new();
        let mut loading = Box::pin(cache.shared(key.clone(), || 0));
        assert!(
            loading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let shared = loading.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(statuses[0].is_active());

        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(2, 8)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(closing_captures.load(Ordering::SeqCst), 1);
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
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
            (8, 0, Some(0), Some(2), false)
        );
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        let error = statuses[0].error().unwrap();
        assert!(error.is_ended());
        assert!(!error.is_cancelled());
        assert!(error.error().is_none());

        owner.close().await.unwrap();
        assert!(
            owner.subscription_statuses(&key)[0]
                .error()
                .unwrap()
                .is_ended()
        );
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (2, 0)
    );
}

#[test]
fn superseded_key_load_failure_retains_physical_join() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "superseded-load-failure",
        "binary",
    ));
    block_on(runtime.run(async {
        let context = || Context::from_waker(Waker::noop());
        let mut first = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(first.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        let mut second = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(second.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 2);
        runtime.run_until_stalled().unwrap();
        let superseded = first.await.unwrap_err();
        assert!(superseded.is_superseded());
        assert!(superseded.error().is_none());
        assert!(superseded.source().is_none());
        assert!(second.as_mut().poll(&mut context()).is_pending());
        backend.complete(1, Err(StorageError(91)));
        runtime.run_until_stalled().unwrap();
        runtime.run_until_stalled().unwrap();
        let error = second.await.unwrap_err();
        let delivered = error.error().unwrap().downcast_ref::<Failure>().unwrap();
        assert!(std::ptr::eq(
            delivered,
            error.source().unwrap().downcast_ref::<Failure>().unwrap()
        ));
        let retained = delivered.clone();
        store
            .read(move |state| {
                let failure = state.load_error().unwrap();
                let source = failure.source().unwrap();
                let retained_source = retained.source().unwrap();
                assert_eq!(failure.operation(), Operation::Load);
                assert_eq!(failure.revision(), None);
                let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                assert_eq!(cause.0, 91);
                assert!(std::ptr::eq(
                    cause,
                    source.downcast_ref::<StorageError>().unwrap()
                ));
                assert_eq!(retained.operation(), Operation::Load);
                assert_eq!(retained.revision(), None);
                assert!(std::ptr::eq(
                    cause,
                    retained.error().downcast_ref::<StorageError>().unwrap()
                ));
                assert!(std::ptr::eq(
                    cause,
                    retained_source.downcast_ref::<StorageError>().unwrap()
                ));
                assert_eq!(*state.value(), 7);
                assert_eq!(state.revision(), 0);
                assert_eq!(state.acknowledged_revision(), None);
                assert!(state.backend_revision().is_none());
                assert!(!state.is_loading());
            })
            .await
            .unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        let mut closing = Box::pin(session.close());
        assert!(closing.as_mut().poll(&mut context()).is_pending());
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(resumed.as_mut().poll(&mut context()).is_pending());
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(2, 99)));
        resumed.await.unwrap();
        runtime.run_until_stalled().unwrap();
        let delivered = delivered.clone();
        store
            .read(move |state| {
                assert_eq!(*state.value(), 7);
                assert_eq!(state.revision(), 0);
                assert_eq!(state.acknowledged_revision(), None);
                assert!(state.backend_revision().is_none());
                assert!(!state.is_loading());
                let failure = state.load_error().unwrap();
                assert_eq!(failure.operation(), Operation::Load);
                assert_eq!(failure.revision(), None);
                assert!(std::ptr::eq(
                    failure.error().downcast_ref::<StorageError>().unwrap(),
                    delivered.error().downcast_ref::<StorageError>().unwrap(),
                ));
            })
            .await
            .unwrap();
        assert!(backend.state.lock().unwrap().loads.is_empty());
        assert!(backend.state.lock().unwrap().saves.is_empty());
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches dropping a key future leaving a live logical load, resurrecting its
// value after physical completion, or treating cancellation as physical join.
#[test]
fn dropped_key_load_clears_loading_but_session_still_joins_physical_operation() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let key = owner.key(SharedKeyIdentity::new::<Binary>("dropped-load", "binary"));
    block_on(runtime.run(async {
        let mut load = Box::pin(async move { key.load(SharedLoadContext::UserInitiated).await });
        assert!(
            load.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(store.read(SharedDocumentState::is_loading).await.unwrap());
        assert_eq!(
            store
                .read(move |state| {
                    assert!(state.is_loading());
                    drop(load);
                    // The queued KeyCancel cannot run during this actor query.
                    assert!(!state.is_loading());
                    (
                        *state.value(),
                        state.revision(),
                        state.acknowledged_revision(),
                    )
                })
                .await
                .unwrap(),
            (7, 0, None)
        );
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        runtime.run_until_stalled().unwrap();
        assert!(!store.read(SharedDocumentState::is_loading).await.unwrap());
        let mut closing = Box::pin(session.close());
        assert!(
            closing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        backend.complete(0, Ok(present(2, 99)));
        closing.await.unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (7, None)
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches committing a prepared value after its Clone closed the owner or
// dropped the waiting key load. Neither cancellation discharges older physical I/O.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps both final-fence races and retained physical joins in one lifecycle trace"
)]
fn final_load_commit_rechecks_session_and_key_cancellation() {
    type OnClone = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;
    struct Value {
        number: u32,
        on_clone: OnClone,
    }
    impl Clone for Value {
        fn clone(&self) -> Self {
            if self.number == 99 {
                let callback = self.on_clone.lock().unwrap().take();
                if let Some(callback) = callback {
                    callback();
                }
            }
            Self {
                number: self.number,
                on_clone: Arc::clone(&self.on_clone),
            }
        }
    }
    struct Encoding(OnClone);
    impl Codec<Value> for Encoding {
        type Error = StorageError;
        fn encode(&self, value: &Value) -> Result<Vec<u8>, StorageError> {
            Binary.encode(&value.number)
        }
        fn decode(&self, bytes: &[u8]) -> Result<Value, StorageError> {
            Ok(Value {
                number: Binary.decode(bytes)?,
                on_clone: Arc::clone(&self.0),
            })
        }
    }

    for close_owner in [true, false] {
        let runtime = DeterministicRuntime::with_step_budget(64);
        let backend = Memory::new();
        let on_clone: OnClone = Arc::new(Mutex::new(None));
        let (state, reducer) = SharedDocument::revisioned(
            Value {
                number: 7,
                on_clone: Arc::clone(&on_clone),
            },
            backend.clone(),
            Encoding(Arc::clone(&on_clone)),
        );
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let owner = Arc::new(SharedDocumentOwner::new(
            store.scope(
                StatePath::new(
                    |state: &SharedDocumentState<Value, u64>| state,
                    |state| state,
                ),
                ActionPath::new(
                    |action: &SharedDocumentAction<Value, u64>| Some(action),
                    |action| action,
                ),
            ),
            Clone::clone,
            session,
        ));
        let key = owner.key(SharedKeyIdentity::new::<Encoding>(
            "final-load-fence",
            "binary",
        ));
        run_document_session_contract(&runtime, async {
            let context = || Context::from_waker(Waker::noop());
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            let mut loading = Some(Box::pin(async move {
                key.load(SharedLoadContext::UserInitiated).await
            }));
            assert!(
                loading
                    .as_mut()
                    .unwrap()
                    .as_mut()
                    .poll(&mut context())
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            assert_eq!(backend.state.lock().unwrap().loads.len(), 2);

            if close_owner {
                let closing_owner = Arc::clone(&owner);
                *on_clone.lock().unwrap() = Some(Box::new(move || {
                    let mut closing = Box::pin(closing_owner.close());
                    assert!(
                        closing
                            .as_mut()
                            .poll(&mut Context::from_waker(Waker::noop()))
                            .is_pending()
                    );
                }));
            } else {
                let cancelled = loading.take().unwrap();
                *on_clone.lock().unwrap() = Some(Box::new(move || drop(cancelled)));
            }

            backend.complete(1, Ok(present(2, 99)));
            runtime.run_until_stalled().unwrap();
            assert!(on_clone.lock().unwrap().is_none());
            if let Some(loading) = loading {
                let error = loading
                    .await
                    .err()
                    .expect("closed session rejects prepared value");
                // Closing the owner also aborts its inherited reply delivery.
                assert!(error.is_ended());
                assert!(!error.is_cancelled());
                assert!(error.error().is_none() && error.source().is_none());
            }
            assert_eq!(
                store
                    .read(|state| (
                        state.value().number,
                        state.revision(),
                        state.backend_revision().copied(),
                        state.is_loading(),
                        state.document().is_aborted(),
                    ))
                    .await
                    .unwrap(),
                (7, 0, None, false, close_owner),
            );
            assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
            assert!(!backend.state.lock().unwrap().closed);

            let mut closing = Box::pin(owner.close());
            assert!(closing.as_mut().poll(&mut context()).is_pending());
            runtime.run_until_stalled().unwrap();
            assert!(closing.as_mut().poll(&mut context()).is_pending());
            backend.complete(0, Ok(present(1, 41)));
            closing.await.unwrap();
            assert_eq!(store.read(|state| state.value().number).await.unwrap(), 7);
            store.shutdown().await.unwrap();
        });
        let storage = backend.state.lock().unwrap();
        assert!(storage.closed && storage.loads.is_empty() && storage.saves.is_empty());
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (2, 0)
        );
    }
}

#[test]
fn cancellation_during_final_value_preparation_cannot_commit_the_prepared_value() {
    struct Value {
        number: u32,
        cancel: Arc<Mutex<Option<rca_persistence::DocumentSubscription>>>,
    }
    impl Clone for Value {
        fn clone(&self) -> Self {
            if self.number == 99
                && let Some(guard) = self.cancel.lock().unwrap().as_ref()
            {
                guard.cancel();
            }
            Self {
                number: self.number,
                cancel: Arc::clone(&self.cancel),
            }
        }
    }
    struct Encoding(Arc<Mutex<Option<rca_persistence::DocumentSubscription>>>);
    impl Codec<Value> for Encoding {
        type Error = StorageError;
        fn encode(&self, value: &Value) -> Result<Vec<u8>, StorageError> {
            Binary.encode(&value.number)
        }
        fn decode(&self, bytes: &[u8]) -> Result<Value, StorageError> {
            Ok(Value {
                number: Binary.decode(bytes)?,
                cancel: Arc::clone(&self.0),
            })
        }
    }
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let cancellation = Arc::new(Mutex::new(None));
    let (state, reducer) = SharedDocument::revisioned(
        Value {
            number: 7,
            cancel: Arc::clone(&cancellation),
        },
        backend.clone(),
        Encoding(Arc::clone(&cancellation)),
    );
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(
                |state: &SharedDocumentState<Value, u64>| state,
                |state| state,
            ),
            ActionPath::new(
                |action: &SharedDocumentAction<Value, u64>| Some(action),
                |action| action,
            ),
        ),
        Clone::clone,
        session,
    );
    let guard = owner
        .observe_changes::<StorageError, _, _, _>(|_| {
            (SharedUpdate::Present(()), || {}, std::future::ready(Ok(())))
        })
        .unwrap();
    *cancellation.lock().unwrap() = Some(guard.clone());
    block_on(runtime.run(async {
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_active());
        backend.complete(0, Ok(present(2, 99)));
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_cancelled());
        assert_eq!(store.read(|state| state.value().number).await.unwrap(), 7);
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn newest_load_error_survives_an_older_success_literal() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        for _ in 0..2 {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
        }
        backend.complete(1, Err(StorageError(91)));
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 99)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.is_loading(),
                    state
                        .load_error()
                        .unwrap()
                        .error()
                        .downcast_ref::<StorageError>()
                        .unwrap()
                        .0
                ))
                .await
                .unwrap(),
            (7, false, 91)
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches converting a conflicting keyed load into a successful current-value
// receipt, or publishing external bytes over the local edit after save failure.
#[test]
fn keyed_load_receipt_reports_conflict_after_the_pending_save_conflicts() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "conflict-receipt",
        "binary",
    ));
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.external_write(9);
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert!(
            load.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        backend.complete_save();
        let save_error = receipt.await.unwrap_err();
        let ReceiptError::Persistence(failure) = save_error else {
            panic!("expected compare-save conflict");
        };
        assert!(failure.error().is::<ConflictDetected>());
        let error = load.await.unwrap_err();
        assert!(error.is_conflict());
        assert!(!error.is_superseded());
        assert!(error.error().is_none());
        store
            .read(|state| {
                assert_eq!(*state.value(), 8);
                assert_eq!(state.acknowledged_revision(), Some(0));
                assert_eq!(state.backend_revision(), Some(&1));
                assert!(!state.is_loading());
                let conflict = state.conflict().unwrap();
                assert_eq!(*conflict.revision(), 2);
                assert_eq!(conflict.value(), Some(&9));
                assert_eq!(conflict.bytes(), Some(9_u32.to_le_bytes().as_slice()));
            })
            .await
            .unwrap();
        assert_eq!(
            backend.state.lock().unwrap().bytes,
            Some(9_u32.to_le_bytes().to_vec())
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}
