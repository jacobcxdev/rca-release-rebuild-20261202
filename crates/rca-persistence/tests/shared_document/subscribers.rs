//! Checks subscriber registration, publication, and the first terminal outcome.

use super::*;

// Removing Subscribe's current-value recapture leaves the first loaded value
// stale. Treating absence as a value would overwrite the retained value/seed.
#[test]
fn document_key_registration_recaptures_present_value_and_reports_absence_in_the_load_gap() {
    for (initial, before_registration, loaded_value, registered_value) in [
        (Some(3), Some(7), 3, 7),
        (Some(3), None, 3, 3),
        (None, None, 5, 5),
    ] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(0, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let owner = document_owner(&store, session);
        let key = owner.key(SharedKeyIdentity::new::<Binary>("handover", "binary"));
        let cache = SharedKeyCache::new();
        block_on(runtime.run(async {
            let mut constructing = Box::pin(cache.reader(key.clone(), || 5));
            assert!(
                constructing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            backend.complete(
                0,
                Ok(BackendSnapshot {
                    revision: 1,
                    bytes: initial.map(|value: u32| value.to_le_bytes().to_vec()),
                }),
            );
            runtime.run_until_stalled().unwrap();

            // The initial load reply is ready, but construction has not consumed
            // it or submitted Subscribe. A second actor load commits in the cut.
            let _ = store.try_send(SharedDocumentAction::reload()).unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(
                0,
                Ok(BackendSnapshot {
                    revision: 2,
                    bytes: before_registration.map(|value: u32| value.to_le_bytes().to_vec()),
                }),
            );
            runtime.run_until_stalled().unwrap();
            assert!(owner.subscription_statuses(&key).is_empty());
            let reader = constructing.await.unwrap();
            assert_eq!(reader.read(|value| *value).unwrap(), loaded_value);
            assert!(owner.subscription_statuses(&key)[0].is_pending());

            runtime.run_until_stalled().unwrap();
            assert_eq!(reader.read(|value| *value).unwrap(), registered_value);
            let statuses = owner.subscription_statuses(&key);
            assert_eq!(statuses.len(), 1);
            assert!(statuses[0].is_active());
            assert_eq!(statuses[0].is_absent(), before_registration.is_none());

            let _ = store.try_send(SharedDocumentAction::reload()).unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(0, Ok(present(3, 11)));
            runtime.run_until_stalled().unwrap();
            assert_eq!(reader.read(|value| *value).unwrap(), 11);
            assert!(!owner.subscription_statuses(&key)[0].is_absent());
            owner.close().await.unwrap();
            store.shutdown().await.unwrap();
        }))
        .unwrap();
    }
}

// Catches swallowing a post-admission delivery failure inside the cache's erased
// subscription guard instead of exposing it through the actual document owner.
#[test]
fn owner_observes_initial_delivery_busy_after_asynchronous_registration() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let route = store.scope(
        StatePath::new(
            |state: &SharedDocumentState<u32, u64>| state,
            |state: &mut SharedDocumentState<u32, u64>| state,
        ),
        ActionPath::new(
            |action: &SharedDocumentAction<u32, u64>| Some(action),
            |action| action,
        ),
    );
    let owner = SharedDocumentOwner::new(route, |value: &u32| *value, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "document-busy",
        "little-endian",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut constructing = Box::pin(cache.shared(key.clone(), || 0));
        assert!(
            constructing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let shared = constructing.await.unwrap();
        shared
            .read(|_| runtime.run_until_stalled().unwrap())
            .unwrap();
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(statuses[0].error().unwrap().is_shared_access());
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches erasing a typed poisoned-reference failure after registration already
// succeeded; the intended owner must still expose the terminal delivery error.
#[test]
fn owner_observes_poisoned_delivery_after_active_registration() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "poisoned-delivery",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut constructing = Box::pin(cache.shared(key.clone(), || 0));
        assert!(
            constructing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let shared = constructing.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(owner.subscription_statuses(&key)[0].is_active());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = shared.read(|_| panic!("poison this shared reference"));
        }))
        .unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"poison this shared reference")
        );
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        let error = statuses[0].error().unwrap();
        assert!(error.is_shared_access());
        assert!(
            error
                .error()
                .unwrap()
                .downcast_ref::<rca_core::SharedAccessError>()
                .unwrap()
                .is_poisoned()
        );
        assert!(shared.read(|value| *value).unwrap_err().is_poisoned());
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        backend.complete_save();
        receipt.await.unwrap();
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn full_key_registration_returns_original_admission_error_without_false_owner_status() {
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
        "full-key-registration",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut constructing = Box::pin(cache.shared(key.clone(), || 0));
        assert!(
            constructing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let _ = store.try_send(SharedDocumentAction::cancel_load()).unwrap();
        assert!(
            constructing
                .await
                .unwrap_err()
                .into_failure()
                .unwrap()
                .is_full()
        );
        assert!(owner.subscription_statuses(&key).is_empty());
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

/// Returns a seeded reader and its captured publication endpoint without an executor.
fn cached_reference_and_subscriber()
-> (rca_core::SharedReader<u32>, rca_core::SharedSubscriber<u32>) {
    use rca_core::{SharedSubscribeContext, SharedSubscriber};

    /// Captures the endpoint while the cache supplies the initial value.
    struct ReferenceKey(Arc<Mutex<Option<SharedSubscriber<u32>>>>);
    impl SharedReaderKey for ReferenceKey {
        type Value = u32;
        type Error = std::convert::Infallible;
        type Subscription = ();

        fn identity(&self) -> SharedKeyIdentity {
            SharedKeyIdentity::new::<Self>("document-subscriber", "u32")
        }
        fn load(
            &self,
            _: SharedLoadContext<'_, u32>,
        ) -> impl Future<Output = Result<Option<u32>, Self::Error>> + Send {
            std::future::ready(Ok(None))
        }
        fn subscribe(
            &self,
            _: SharedSubscribeContext,
            subscriber: SharedSubscriber<u32>,
        ) -> Result<(), Self::Error> {
            *self.0.lock().unwrap() = Some(subscriber);
            Ok(())
        }
    }

    let subscriber = Arc::new(Mutex::new(None));
    let cache = SharedKeyCache::new();
    let mut loading = Box::pin(cache.reader(ReferenceKey(Arc::clone(&subscriber)), || 3));
    let Poll::Ready(Ok(reader)) = loading
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("an immediate seed-only provider must construct without a driver");
    };
    let subscriber = subscriber.lock().unwrap().take().unwrap();
    (reader, subscriber)
}

// Catches returning a live registration or misclassifying an ended Store as
// mailbox pressure or session closure while its captured owner still exists.
#[test]
fn retained_owner_rejects_subscription_after_store_shutdown() {
    use rca_core::SharedSubscribeContext;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let route = store.scope(
        StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
        ActionPath::new(
            |action: &SharedDocumentAction<u32, u64>| Some(action),
            |action| action,
        ),
    );
    let weak_route = route.downgrade();
    let captures = Arc::new(AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        route,
        move |value: &u32| {
            capturing.fetch_add(1, Ordering::SeqCst);
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "stopped-store-subscription",
        "binary",
    ));
    let (reader, subscriber) = cached_reference_and_subscriber();

    run_document_session_contract(&runtime, async {
        store.shutdown().await.unwrap();
        assert!(weak_route.upgrade().is_some());
        assert!(!backend.state.lock().unwrap().closed);

        let error = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
            .unwrap_err();
        assert!(error.is_ended());
        assert!(!error.is_full());
        assert!(!error.is_session());
        assert_eq!(
            error.to_string().lines().next(),
            Some("document key Ended failed")
        );
        assert!(error.error().is_none());
        assert!(error.source().is_none());
        assert!(owner.subscription_statuses(&key).is_empty());
        assert_eq!(reader.read(|value| *value).unwrap(), 3);
        assert_eq!(captures.load(Ordering::SeqCst), 0);

        owner.close().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
    assert!(storage.bytes.is_none());
}

// Catches publishing a snapshot after its capture callback revoked this
// registration, both during initial delivery and later actor publication.
#[test]
fn capture_time_subscription_cancellation_keeps_the_last_delivered_value() {
    use rca_core::SharedSubscribeContext;
    use rca_persistence::DocumentSubscription;
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (cancel_at, retained, capture_count) in [(7, 3, 1), (9, 7, 2)] {
        let runtime = DeterministicRuntime::with_step_budget(64);
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let cancellation: Arc<Mutex<Option<DocumentSubscription>>> = Arc::new(Mutex::new(None));
        let cancelling = Arc::clone(&cancellation);
        let captures = Arc::new(AtomicUsize::new(0));
        let capturing = Arc::clone(&captures);
        let owner = SharedDocumentOwner::new(
            store.scope(
                StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
                ActionPath::new(
                    |action: &SharedDocumentAction<u32, u64>| Some(action),
                    |action| action,
                ),
            ),
            move |value: &u32| {
                capturing.fetch_add(1, Ordering::SeqCst);
                if *value == cancel_at {
                    let guard = cancelling.lock().unwrap().take().unwrap();
                    guard.cancel();
                }
                *value
            },
            session,
        );
        let key = owner.key(SharedKeyIdentity::new::<Binary>("capture-cancel", "binary"));
        let (reader, subscriber) = cached_reference_and_subscriber();

        run_document_session_contract(&runtime, async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(0, Ok(present(1, 7)));
            runtime.run_until_stalled().unwrap();
            let guard = key
                .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
                .unwrap();
            *cancellation.lock().unwrap() = Some(guard.clone());
            assert!(guard.status().is_pending());
            runtime.run_until_stalled().unwrap();
            assert_eq!(reader.read(|value| *value).unwrap(), retained);
            if cancel_at == 7 {
                assert!(guard.status().is_cancelled());
            } else {
                assert!(guard.status().is_active());
            }

            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(0, Ok(present(2, 9)));
            runtime.run_until_stalled().unwrap();
            assert_eq!(reader.read(|value| *value).unwrap(), retained);
            assert_eq!(captures.load(Ordering::SeqCst), capture_count);
            assert!(guard.status().is_cancelled());
            assert!(guard.status().error().is_none());
            assert!(cancellation.lock().unwrap().is_none());
            assert_eq!(
                store
                    .read(|state| {
                        (
                            *state.value(),
                            state.revision(),
                            state.backend_revision().copied(),
                        )
                    })
                    .await
                    .unwrap(),
                (9, 0, Some(2))
            );
            owner.close().await.unwrap();
            assert!(guard.status().is_cancelled());
            store.shutdown().await.unwrap();
        });
        let storage = backend.state.lock().unwrap();
        assert!(storage.closed);
        assert!(storage.loads.is_empty() && storage.saves.is_empty());
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (2, 0)
        );
    }
}

// Cancellation from a displaced value must survive the post-publication status update.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps displaced-value cancellation and later delivery in one public lifecycle trace"
)]
fn displaced_value_cancellation_cannot_be_revived_by_subscription_activation() {
    use rca_core::{SharedSubscribeContext, SharedSubscriber};
    use rca_persistence::DocumentSubscription;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Cancellation {
        guard: Mutex<Option<DocumentSubscription>>,
        drops: AtomicUsize,
    }

    #[derive(Clone)]
    struct Value {
        number: u32,
        cancellation: Option<Arc<Cancellation>>,
    }

    impl Drop for Value {
        fn drop(&mut self) {
            if let Some(cancellation) = &self.cancellation {
                let guard = cancellation.guard.lock().unwrap().take().unwrap();
                assert!(guard.status().is_pending());
                // Reenters the registration fences from the displaced-value destructor.
                guard.cancel();
                assert!(guard.status().is_cancelled());
                cancellation.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    struct Encoding;
    impl Codec<Value> for Encoding {
        type Error = StorageError;

        fn encode(&self, value: &Value) -> Result<Vec<u8>, StorageError> {
            Binary.encode(&value.number)
        }

        fn decode(&self, bytes: &[u8]) -> Result<Value, StorageError> {
            Binary.decode(bytes).map(|number| Value {
                number,
                cancellation: None,
            })
        }
    }

    struct ReferenceKey(Arc<Mutex<Option<SharedSubscriber<Value>>>>);
    impl SharedReaderKey for ReferenceKey {
        type Value = Value;
        type Error = std::convert::Infallible;
        type Subscription = ();

        fn identity(&self) -> SharedKeyIdentity {
            SharedKeyIdentity::new::<Self>("displaced-cancellation", "value")
        }

        fn load(
            &self,
            _: SharedLoadContext<'_, Value>,
        ) -> impl Future<Output = Result<Option<Value>, Self::Error>> + Send {
            std::future::ready(Ok(None))
        }

        fn subscribe(
            &self,
            _: SharedSubscribeContext,
            subscriber: SharedSubscriber<Value>,
        ) -> Result<(), Self::Error> {
            *self.0.lock().unwrap() = Some(subscriber);
            Ok(())
        }
    }

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(
        Value {
            number: 7,
            cancellation: None,
        },
        backend.clone(),
        Encoding,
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
    let key = owner.key(SharedKeyIdentity::new::<Encoding>(
        "displaced-cancellation",
        "binary",
    ));
    let cancellation = Arc::new(Cancellation {
        guard: Mutex::new(None),
        drops: AtomicUsize::new(0),
    });
    let subscriber = Arc::new(Mutex::new(None));
    let cache = SharedKeyCache::new();

    run_document_session_contract(&runtime, async {
        let reader = cache
            .reader(ReferenceKey(Arc::clone(&subscriber)), || Value {
                number: 3,
                cancellation: Some(Arc::clone(&cancellation)),
            })
            .await
            .unwrap();
        let subscriber = subscriber.lock().unwrap().take().unwrap();
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();

        let guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
            .unwrap();
        *cancellation.guard.lock().unwrap() = Some(guard.clone());
        assert!(guard.status().is_pending());
        assert_eq!(cancellation.drops.load(Ordering::SeqCst), 0);
        runtime.run_until_stalled().unwrap();

        // The replacement committed before its displaced value cancelled the guard.
        assert_eq!(reader.read(|value| value.number).unwrap(), 7);
        assert!(guard.status().is_cancelled());
        assert!(!guard.status().is_active());
        assert!(!guard.status().is_finished());
        assert!(guard.status().error().is_none());
        assert_eq!(cancellation.drops.load(Ordering::SeqCst), 1);
        assert!(cancellation.guard.lock().unwrap().is_none());

        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| state.value().number).await.unwrap(), 9);
        assert_eq!(reader.read(|value| value.number).unwrap(), 7);
        assert!(guard.status().is_cancelled());
        assert!(guard.status().error().is_none());
        assert_eq!(cancellation.drops.load(Ordering::SeqCst), 1);

        owner.close().await.unwrap();
        assert!(guard.status().is_cancelled());
        store.shutdown().await.unwrap();
        drop(reader);
        assert_eq!(cancellation.drops.load(Ordering::SeqCst), 1);
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (2, 0)
    );
}

// Catches reporting Active when initial capture drops the last destination
// reader, or retaining that failed registration for later publication.
#[test]
fn initial_capture_losing_the_final_reader_reports_ended() {
    use rca_core::SharedSubscribeContext;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let (reader, subscriber) = cached_reference_and_subscriber();
    let destination = Arc::new(Mutex::new(Some(reader)));
    let retiring = Arc::clone(&destination);
    let captures = Arc::new(AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            capturing.fetch_add(1, Ordering::SeqCst);
            let reader = retiring.lock().unwrap().take().unwrap();
            drop(reader);
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "capture-reader-drop",
        "binary",
    ));

    run_document_session_contract(&runtime, async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber.clone())
            .unwrap();
        assert!(guard.status().is_pending());
        runtime.run_until_stalled().unwrap();
        assert!(destination.lock().unwrap().is_none());
        assert!(subscriber.prepare_publication().is_none());
        let status = guard.status();
        let error = status
            .error()
            .expect("initial delivery has no remaining destination");
        assert!(error.is_ended());
        assert!(!status.is_active());
        assert!(!status.is_cancelled());
        assert!(error.error().is_none());
        assert!(error.source().is_none());

        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(captures.load(Ordering::SeqCst), 1);
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
        assert!(guard.status().error().unwrap().is_ended());
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (2, 0)
    );
}

// Catches accepting a subscriber from another live session or from a session
// that expired after enqueueing, before invoking capture or starting I/O.
#[test]
fn foreign_subscription_admission_preserves_the_destination_and_original_session_error() {
    use rca_core::SharedSubscribeContext;
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (expire_before_reduction, expected_error) in [
        (false, "document key WrongSession failed"),
        (true, "document key Closed failed"),
    ] {
        let runtime = DeterministicRuntime::with_step_budget(64);
        let backend = Memory::new();
        let foreign_backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let (_, foreign_reducer) = SharedDocument::revisioned(23, foreign_backend.clone(), Binary);
        let foreign_session = foreign_reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let owner = document_owner(&store, session);
        let captures = Arc::new(AtomicUsize::new(0));
        let capturing = Arc::clone(&captures);
        let mismatched = SharedDocumentOwner::new(
            store.scope(
                StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
                ActionPath::new(
                    |action: &SharedDocumentAction<u32, u64>| Some(action),
                    |action| action,
                ),
            ),
            move |value: &u32| {
                capturing.fetch_add(1, Ordering::SeqCst);
                *value
            },
            foreign_session.clone(),
        );
        let key = mismatched.key(SharedKeyIdentity::new::<Binary>(
            "foreign-subscribe",
            "binary",
        ));
        let (reader, subscriber) = cached_reference_and_subscriber();
        let guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
            .unwrap();
        assert!(guard.status().is_pending());
        let mut foreign = Some((mismatched, foreign_reducer, foreign_session));

        run_document_session_contract(&runtime, async {
            if expire_before_reduction {
                let (mismatched, reducer, session) = foreign.take().unwrap();
                let mut closing = Box::pin(session.close());
                assert!(matches!(
                    closing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop())),
                    Poll::Ready(Ok(()))
                ));
                drop(closing);
                drop((mismatched, reducer, session));
            }
            runtime.run_until_stalled().unwrap();
            let status = guard.status();
            let error = status
                .error()
                .expect("foreign subscription must be rejected");
            assert!(error.is_session());
            assert_eq!(error.to_string().lines().next(), Some(expected_error));
            assert!(!error.is_ended());
            assert!(!status.is_active());
            assert!(!status.is_cancelled());
            assert!(error.error().is_none());
            assert!(error.source().is_none());
            assert_eq!(captures.load(Ordering::SeqCst), 0);
            assert_eq!(reader.read(|value| *value).unwrap(), 3);
            assert_eq!(
                store
                    .read(|state| (*state.value(), state.revision()))
                    .await
                    .unwrap(),
                (7, 0)
            );
            for storage in [&backend, &foreign_backend] {
                let storage = storage.state.lock().unwrap();
                assert_eq!(
                    (storage.revisioned_load_calls, storage.revisioned_save_calls),
                    (0, 0)
                );
                assert!(storage.loads.is_empty() && storage.saves.is_empty());
            }
            if let Some((mismatched, reducer, session)) = foreign.take() {
                session.close().await.unwrap();
                drop((mismatched, reducer, session));
            }
            owner.close().await.unwrap();
            store.shutdown().await.unwrap();
        });
        assert!(backend.state.lock().unwrap().closed);
        assert!(foreign_backend.state.lock().unwrap().closed);
    }
}

/// Loads value seven and retains a separate owner of its active subscription.
///
/// The caller can drop the reader independently of the returned subscription.
async fn cached_reader_and_retained_subscription(
    runtime: &DeterministicRuntime,
    backend: &Memory,
    key: rca_persistence::DocumentKey<u32, u64>,
) -> (
    rca_core::SharedReader<u32>,
    rca_persistence::DocumentSubscription,
) {
    use rca_core::{SharedSubscribeContext, SharedSubscriber};
    use rca_persistence::{DocumentKey, DocumentKeyError, DocumentSubscription};

    /// Delegates storage operations while capturing a second subscription owner.
    struct RetainedKey {
        key: DocumentKey<u32, u64>,
        subscription: Arc<Mutex<Option<DocumentSubscription>>>,
    }
    impl SharedReaderKey for RetainedKey {
        type Value = u32;
        type Error = DocumentKeyError;
        type Subscription = DocumentSubscription;

        fn identity(&self) -> SharedKeyIdentity {
            self.key.identity()
        }
        fn load(
            &self,
            context: SharedLoadContext<'_, u32>,
        ) -> impl Future<Output = Result<Option<u32>, DocumentKeyError>> + Send {
            self.key.load(context)
        }
        fn subscribe(
            &self,
            context: SharedSubscribeContext,
            subscriber: SharedSubscriber<u32>,
        ) -> Result<DocumentSubscription, DocumentKeyError> {
            let guard = self.key.subscribe(context, subscriber)?;
            *self.subscription.lock().unwrap() = Some(guard.clone());
            Ok(guard)
        }
    }

    let subscription = Arc::new(Mutex::new(None));
    let cache = SharedKeyCache::new();
    let mut loading = Box::pin(cache.reader(
        RetainedKey {
            key,
            subscription: Arc::clone(&subscription),
        },
        || 0,
    ));
    assert!(
        loading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    runtime.run_until_stalled().unwrap();
    backend.complete(0, Ok(present(1, 7)));
    runtime.run_until_stalled().unwrap();
    let reader = loading.await.unwrap();
    runtime.run_until_stalled().unwrap();
    let guard = subscription.lock().unwrap().take().unwrap();
    assert!(guard.status().is_active());
    assert_eq!(reader.read(|value| *value).unwrap(), 7);
    (reader, guard)
}

// Retired registrations must release captures without callbacks or stalled progress.
#[test]
fn cancelled_or_dropped_registration_releases_capture_without_later_delivery() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for retain_cancelled in [false, true] {
        let runtime = DeterministicRuntime::with_step_budget(64);
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        let captures = Arc::new(AtomicUsize::new(0));
        let capturing = Arc::clone(&captures);
        let owner = SharedDocumentOwner::new(
            store.scope(
                StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
                ActionPath::new(
                    |action: &SharedDocumentAction<u32, u64>| Some(action),
                    |action| action,
                ),
            ),
            move |value: &u32| {
                capturing.fetch_add(1, Ordering::SeqCst);
                *value
            },
            session.clone(),
        );
        let key = owner.key(SharedKeyIdentity::new::<Binary>(
            "retired-subscription",
            "binary",
        ));
        run_document_session_contract(&runtime, async {
            let (reader, guard) =
                cached_reader_and_retained_subscription(&runtime, &backend, key.clone()).await;
            assert_eq!(captures.load(Ordering::SeqCst), 2);
            let (reader, guard) = if retain_cancelled {
                guard.cancel();
                assert!(guard.status().is_cancelled());
                (Some(reader), Some(guard))
            } else {
                drop(reader);
                drop(guard);
                (None, None)
            };
            drop(key);
            drop(owner);
            assert_eq!(Arc::strong_count(&captures), 2);

            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(0, Ok(present(2, 9)));
            runtime.run_until_stalled().unwrap();
            assert_eq!(captures.load(Ordering::SeqCst), 2);
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.revision(),
                        state.backend_revision().copied(),
                        state.is_loading()
                    ))
                    .await
                    .unwrap(),
                (9, 0, Some(2), false)
            );
            if let Some(reader) = &reader {
                assert_eq!(reader.read(|value| *value).unwrap(), 7);
            }
            if let Some(guard) = &guard {
                assert!(guard.status().is_cancelled());
                assert!(guard.status().error().is_none());
            }
            drop(reader);
            drop(guard);
            assert_eq!(Arc::strong_count(&captures), 1);
            session.close().await.unwrap();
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
}

// Abort must release an expired registration's capture without publishing again.
#[test]
fn abort_releases_an_expired_subscription_without_changing_its_reader() {
    use rca_core::SharedSubscribeContext;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let captures = Arc::new(AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            capturing.fetch_add(1, Ordering::SeqCst);
            *value
        },
        session.clone(),
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>("expired-abort", "binary"));
    let (reader, subscriber) = cached_reference_and_subscriber();

    run_document_session_contract(&runtime, async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_active());
        assert_eq!(reader.read(|value| *value).unwrap(), 7);
        assert_eq!(captures.load(Ordering::SeqCst), 1);
        drop(guard);
        drop(key);
        drop(owner);
        assert_eq!(Arc::strong_count(&captures), 2);

        // No publication or replacement subscription has pruned the weak entry.
        let _ = store.send(SharedDocumentAction::abort()).await.unwrap();
        assert_eq!(Arc::strong_count(&captures), 1);
        assert_eq!(captures.load(Ordering::SeqCst), 1);
        assert_eq!(reader.read(|value| *value).unwrap(), 7);
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.document().is_aborted(),
                    state.is_loading(),
                ))
                .await
                .unwrap(),
            (7, true, false)
        );
        session.close().await.unwrap();
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 0)
    );
}

// Losing the captured reference must end its retained guard, not leave it active.
#[test]
fn retained_subscription_reports_ended_after_final_reader_is_dropped() {
    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "orphaned-subscription",
        "binary",
    ));
    run_document_session_contract(&runtime, async {
        let (reader, guard) =
            cached_reader_and_retained_subscription(&runtime, &backend, key.clone()).await;
        drop(reader);
        assert!(guard.status().is_active());
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
        let status = guard.status();
        let error = status.error().unwrap();
        assert!(error.is_ended());
        assert!(!status.is_cancelled());
        assert!(error.error().is_none());
        assert!(error.source().is_none());

        guard.cancel();
        assert!(guard.status().error().unwrap().is_ended());
        drop(guard);
        assert!(owner.subscription_statuses(&key).is_empty());
        owner.close().await.unwrap();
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

// Catches a cancelled queued subscriber invoking capture or becoming active
// after the last cached reader has already relinquished publication authority.
#[test]
fn dropped_cached_reader_cancels_queued_document_subscription() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            capturing.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "queued-subscribe",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut loading = Box::pin(cache.reader(key.clone(), || 0));
        assert!(
            loading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let reader = loading.await.unwrap();
        assert_eq!(reader.read(|value| *value).unwrap(), 7);
        assert!(owner.subscription_statuses(&key)[0].is_pending());
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(reader);
        assert!(owner.subscription_statuses(&key)[0].is_cancelled());
        runtime.run_until_stalled().unwrap();
        assert!(owner.subscription_statuses(&key).is_empty());
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches accepting a queued subscription after document abort, or confusing
// its ended registration with closure of the still-open resource session.
#[test]
fn queued_document_subscription_after_abort_reports_ended_without_capture() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            capturing.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "aborted-subscribe",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut loading = Box::pin(cache.reader(key.clone(), || 0));
        assert!(
            loading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let abort = store.try_send(SharedDocumentAction::abort()).unwrap();
        // Consume the ready load reply without driving the actor: Subscribe is
        // admitted behind Abort, while the resource session remains open.
        let Poll::Ready(Ok(reader)) = loading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("the completed load must admit its queued subscription");
        };
        assert!(owner.subscription_statuses(&key)[0].is_pending());
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        runtime.run_until_stalled().unwrap();
        abort.finish().await.unwrap().finish().await;
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(!statuses[0].is_active());
        assert!(!statuses[0].is_cancelled());
        let error = statuses[0]
            .error()
            .expect("aborted subscription is rejected");
        assert!(error.is_ended());
        assert!(!error.is_session());
        assert!(error.error().is_none());
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(reader.read(|value| *value).unwrap(), 7);
        assert!(
            store
                .read(|state| state.document().is_aborted())
                .await
                .unwrap()
        );
        assert!(!backend.state.lock().unwrap().closed);
        drop(reader);
        assert!(owner.subscription_statuses(&key).is_empty());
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

// Catches a retained queued subscriber becoming active or capturing after the
// resource session has physically closed, rather than reporting terminal Closed.
#[test]
fn retained_queued_document_subscription_reports_closed_without_capture() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let capturing = Arc::clone(&captures);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, u64>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            capturing.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *value
        },
        session.clone(),
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "closed-subscribe",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut loading = Box::pin(cache.reader(key.clone(), || 0));
        assert!(
            loading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        // Consume only the completed load reply, leaving Subscribe queued.
        let Poll::Ready(Ok(reader)) = loading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("the completed load must admit its queued subscription");
        };
        assert!(owner.subscription_statuses(&key)[0].is_pending());
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut closing = Box::pin(session.close());
        assert!(matches!(
            closing
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        drop(closing);
        assert!(backend.state.lock().unwrap().closed);
        assert!(owner.subscription_statuses(&key)[0].is_pending());
        runtime.run_until_stalled().unwrap();
        let statuses = owner.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(!statuses[0].is_pending());
        assert!(!statuses[0].is_active());
        assert!(!statuses[0].is_cancelled());
        assert!(!statuses[0].is_finished());
        let error = statuses[0]
            .error()
            .expect("closed subscription is rejected");
        assert!(error.is_session());
        assert!(!error.is_ended());
        assert!(!error.is_cancelled());
        assert_eq!(
            error.to_string().lines().next(),
            Some("document key Closed failed")
        );
        assert!(error.error().is_none());
        assert!(error.source().is_none());
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);
        owner.close().await.unwrap();
        assert!(
            owner.subscription_statuses(&key)[0]
                .error()
                .expect("terminal failure survives owner cleanup")
                .is_session()
        );
        assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(reader.read(|value| *value).unwrap(), 7);
        drop(reader);
        assert!(owner.subscription_statuses(&key).is_empty());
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

// A retained route cannot keep an expired persistence session alive or reacquire I/O.
#[test]
fn retained_route_reports_closed_after_the_final_document_session_is_dropped() {
    use rca_core::{SharedKey, SharedSubscribeContext};

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let route = store.scope(
        StatePath::new(|state: &SharedDocumentState<u32, u64>| state, |state| state),
        ActionPath::new(
            |action: &SharedDocumentAction<u32, u64>| Some(action),
            |action| action,
        ),
    );
    let owner = SharedDocumentOwner::new(route.clone(), |value: &u32| *value, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "expired-session",
        "binary",
    ));
    let (reader, subscriber) = cached_reference_and_subscriber();

    run_document_session_contract(&runtime, async {
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
        drop(owner);
        runtime.run_until_stalled().unwrap();
        assert!(route.downgrade().upgrade().is_some());

        let mut saving = Box::pin(key.save(&99));
        let Poll::Ready(Err(save_error)) = saving
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("save must reject the expired session before actor admission");
        };
        drop(saving);
        let load_error = key
            .load(SharedLoadContext::UserInitiated)
            .await
            .unwrap_err();
        let subscribe_error = key
            .subscribe(SharedSubscribeContext::UserInitiated, subscriber)
            .unwrap_err();
        for error in [save_error, load_error, subscribe_error] {
            assert!(error.is_session());
            assert_eq!(
                error.to_string().lines().next(),
                Some("document key Closed failed")
            );
            assert!(!error.is_ended());
            assert!(error.error().is_none());
            assert!(error.source().is_none());
        }
        assert_eq!(reader.read(|value| *value).unwrap(), 3);
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
    assert!(storage.bytes.is_none());
}

// Reusing one key must retain live peers without reviving its retired subscriber.
#[test]
fn reused_document_key_delivers_to_live_subscribers_after_retiring_a_registration() {
    use rca_core::SharedSubscribeContext;

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>("reused-key", "binary"));
    let (retired, retired_subscriber) = cached_reference_and_subscriber();
    let (first, first_subscriber) = cached_reference_and_subscriber();
    let (second, second_subscriber) = cached_reference_and_subscriber();

    run_document_session_contract(&runtime, async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let retired_guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, retired_subscriber)
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(retired_guard.status().is_active());
        assert_eq!(retired.read(|value| *value).unwrap(), 7);
        drop(retired_guard);

        let first_guard = key
            .subscribe(SharedSubscribeContext::UserInitiated, first_subscriber)
            .unwrap();
        let second_guard = key
            .clone()
            .subscribe(SharedSubscribeContext::UserInitiated, second_subscriber)
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(first_guard.status().is_active());
        assert!(second_guard.status().is_active());
        assert_eq!(owner.subscription_statuses(&key).len(), 2);
        assert_eq!(first.read(|value| *value).unwrap(), 7);
        assert_eq!(second.read(|value| *value).unwrap(), 7);

        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 9)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(first.read(|value| *value).unwrap(), 9);
        assert_eq!(second.read(|value| *value).unwrap(), 9);
        assert_eq!(retired.read(|value| *value).unwrap(), 7);
        assert!(first_guard.status().is_active());
        assert!(second_guard.status().is_active());
        owner.close().await.unwrap();
        assert!(first_guard.status().is_cancelled());
        assert!(second_guard.status().is_cancelled());
        store.shutdown().await.unwrap();
    });
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (2, 0)
    );
}
