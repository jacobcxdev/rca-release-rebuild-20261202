//! Checks that keys retain only their captured route and session authority.

use super::*;

// Catches a key retaining the strong Store driver or recreating a captured route.
#[test]
fn document_key_loses_attachment_when_its_explicit_owner_drops() {
    use rca_core::SharedKey;

    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    // Diagnostic inspection must neither reveal values nor retain hidden owners.
    for diagnostic in [
        format!("{state:?}"),
        format!("{reducer:?}"),
        format!("{session:?}"),
    ] {
        assert!(!diagnostic.contains('7'));
        assert!(diagnostic.starts_with("SharedDocument"));
    }
    assert_eq!(*state.value(), 7);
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
    let owner = SharedDocumentOwner::new(route, |value: &u32| *value, session.clone());
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "document-owner",
        "little-endian",
    ));
    for diagnostic in [format!("{owner:?}"), format!("{key:?}")] {
        assert!(!diagnostic.contains("document-owner"));
        assert!(!diagnostic.contains("little-endian"));
        assert!(!diagnostic.contains('7'));
    }
    drop(owner);
    let mut saving = Box::pin(key.save(&99));
    let Poll::Ready(Err(error)) = saving
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("save must reject the expired owner before actor admission");
    };
    assert!(error.is_ended());
    assert!(!error.is_session());
    assert_eq!(
        error.to_string().lines().next(),
        Some("document key Ended failed")
    );
    assert!(error.error().is_none());
    assert!(error.source().is_none());
    drop(saving);
    run_document_session_contract(&runtime, async {
        assert!(
            key.load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (7, 0, None)
        );
        store.shutdown().await.unwrap();
        session.close().await.unwrap();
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

// Catches leaking another session's registrations or disturbing their delivery.
#[test]
fn document_owner_statuses_do_not_cross_session_boundaries() {
    use rca_core::SharedKey;

    let runtime = DeterministicRuntime::new();
    let backend_a = Memory::new();
    let backend_b = Memory::new();
    backend_b.external_write(7);
    let (state_a, reducer_a) = SharedDocument::new(3, backend_a.clone(), Binary);
    let (state_b, reducer_b) = SharedDocument::new(7, backend_b.clone(), Binary);
    let session_a = reducer_a.session();
    let session_b = reducer_b.session();
    let store_a = Store::new(state_a, reducer_a, runtime.runtime());
    let store_b = Store::new(state_b, reducer_b, runtime.runtime());
    let owner_a = document_owner(&store_a, session_a);
    let owner_b = document_owner(&store_b, session_b);
    let key = owner_b.key(SharedKeyIdentity::new::<Binary>("session-status", "binary"));
    let cache = SharedKeyCache::new();

    run_document_session_contract(&runtime, async {
        let shared = cache.shared(key.clone(), || 0).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let statuses = owner_b.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(statuses[0].is_active());
        assert!(owner_a.subscription_statuses(&key).is_empty());
        assert_eq!(shared.read(|value| *value).unwrap(), 7);

        key.save(&9).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(shared.read(|value| *value).unwrap(), 9);
        let statuses = owner_b.subscription_statuses(&key);
        assert_eq!(statuses.len(), 1);
        assert!(statuses[0].is_active());
        assert!(owner_a.subscription_statuses(&key).is_empty());
        assert_eq!(store_a.read(|state| *state.value()).await.unwrap(), 3);
        assert!(backend_a.state.lock().unwrap().bytes.is_none());
        assert_eq!(
            backend_b.state.lock().unwrap().bytes,
            Some(9_u32.to_le_bytes().to_vec())
        );
        owner_a.close().await.unwrap();
        owner_b.close().await.unwrap();
        store_a.shutdown().await.unwrap();
        store_b.shutdown().await.unwrap();
    });
}

// Catches validating only route liveness before a key save mutates its document.
#[test]
fn mismatched_document_key_save_aborts_without_admitting_storage_work() {
    use rca_core::SharedKey;

    let runtime = DeterministicRuntime::new();
    let backend_a = Memory::new();
    let backend_b = Memory::new();
    let (state_a, reducer_a) = SharedDocument::revisioned(7, backend_a.clone(), Binary);
    let (state_b, reducer_b) = SharedDocument::revisioned(23, backend_b.clone(), Binary);
    let session_a = reducer_a.session();
    let session_b = reducer_b.session();
    let store_a = Store::new(state_a, reducer_a, runtime.runtime());
    let store_b = Store::new(state_b, reducer_b, runtime.runtime());
    let owner_a = document_owner(&store_a, session_a);
    let owner_b = document_owner(&store_b, session_b.clone());
    let mismatched = document_owner(&store_a, session_b);
    let wrong_key = mismatched.key(SharedKeyIdentity::new::<Binary>("wrong-save", "binary"));
    let right_key = owner_a.key(SharedKeyIdentity::new::<Binary>("right-save", "binary"));

    run_document_session_contract(&runtime, async {
        let _ = store_a.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend_a.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let mut rejected = Box::pin(wrong_key.save(&99));
        assert!(
            rejected
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        let Poll::Ready(Err(error)) = rejected
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("mismatched save must settle without storage work");
        };
        drop(rejected);
        assert!(matches!(
            error.error().unwrap().downcast_ref::<ReceiptError>(),
            Some(ReceiptError::Aborted)
        ));
        for (store, expected, acknowledged) in [(&store_a, 7, Some(0)), (&store_b, 23, None)] {
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.revision(),
                        state.acknowledged_revision(),
                        state.document().pending_barrier_count()
                    ))
                    .await
                    .unwrap(),
                (expected, 0, acknowledged, 0)
            );
        }
        for (backend, loads) in [(&backend_a, 1), (&backend_b, 0)] {
            let state = backend.state.lock().unwrap();
            assert_eq!(
                (state.revisioned_load_calls, state.revisioned_save_calls),
                (loads, 0)
            );
            assert!(state.bytes.is_none());
        }
        // Closing this owner would fence B. A rejects a close for B's session.
        drop(mismatched);

        let mut save = Box::pin(right_key.save(&11));
        assert!(
            save.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend_a.complete_save();
        runtime.run_until_stalled().unwrap();
        assert!(matches!(
            save.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        drop(save);
        assert_eq!(
            store_a
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (11, 1, Some(1))
        );
        assert_eq!(
            backend_a.state.lock().unwrap().bytes,
            Some(11_u32.to_le_bytes().to_vec())
        );
        assert_eq!(backend_b.state.lock().unwrap().revisioned_save_calls, 0);
        owner_a.close().await.unwrap();
        owner_b.close().await.unwrap();
        store_a.shutdown().await.unwrap();
        store_b.shutdown().await.unwrap();
    });
}

// Rejecting a live but incorrectly paired session must precede provider admission.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps the paired live-session schedules and independent ownership oracles together"
)]
fn captured_key_load_validates_exact_session() {
    for matched in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend_a = Memory::new();
        let backend_b = Memory::new();
        let (state_a, reducer_a) = SharedDocument::revisioned(7, backend_a.clone(), Binary);
        let (state_b, reducer_b) = SharedDocument::revisioned(23, backend_b.clone(), Binary);
        let session_a = reducer_a.session();
        let session_b = reducer_b.session();
        let store_a = Store::new(state_a, reducer_a, runtime.runtime());
        let store_b = Store::new(state_b, reducer_b, runtime.runtime());
        let owner_a = document_owner(&store_a, session_a.clone());
        let owner_b = document_owner(&store_b, session_b.clone());
        let input_owner = document_owner(
            &store_a,
            if matched {
                session_a.clone()
            } else {
                session_b.clone()
            },
        );
        let key = input_owner.key(SharedKeyIdentity::new::<Binary>("session-pair", "binary"));
        block_on(runtime.run(async {
            let context = || Context::from_waker(Waker::noop());
            let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
            assert!(load.as_mut().poll(&mut context()).is_pending());
            runtime.run_until_stalled().unwrap();
            runtime.run_until_stalled().unwrap();
            assert_eq!(
                backend_a.state.lock().unwrap().loads.len(),
                usize::from(matched)
            );
            assert!(backend_b.state.lock().unwrap().loads.is_empty());
            for backend in [&backend_a, &backend_b] {
                let storage = backend.state.lock().unwrap();
                assert!(storage.saves.is_empty());
                assert_eq!(storage.revision, 1);
                assert!(storage.bytes.is_none());
                assert!(!storage.closed);
            }
            assert_eq!(
                store_a
                    .read(|state| (
                        *state.value(),
                        state.revision(),
                        state.acknowledged_revision(),
                        state.is_loading()
                    ))
                    .await
                    .unwrap(),
                (7, 0, None, matched)
            );
            if matched {
                assert!(load.as_mut().poll(&mut context()).is_pending());
                backend_a.complete(0, Ok(present(2, 99)));
                runtime.run_until_stalled().unwrap();
                runtime.run_until_stalled().unwrap();
                assert_eq!(load.await.unwrap(), Some(99));
            } else {
                let error = load.await.unwrap_err();
                assert!(error.is_session());
                assert!(!error.is_ended());
                assert!(!error.is_full());
                assert!(!error.is_superseded());
                assert!(!error.is_cancelled());
                assert!(!error.is_conflict());
                assert!(!error.is_shared_access());
                assert!(error.error().is_none());
                assert!(error.source().is_none());
                assert_eq!(
                    error.to_string().lines().next(),
                    Some("document key WrongSession failed")
                );
            }
            for (store, expected_value, expected_ack, expected_backend) in [
                (
                    &store_a,
                    if matched { 99 } else { 7 },
                    matched.then_some(0),
                    matched.then_some(2),
                ),
                (&store_b, 23, None, None),
            ] {
                store
                    .read(move |state| {
                        assert_eq!(*state.value(), expected_value);
                        assert_eq!(state.revision(), 0);
                        assert_eq!(state.acknowledged_revision(), expected_ack);
                        assert_eq!(state.backend_revision().copied(), expected_backend);
                        assert!(state.load_error().is_none());
                        assert!(state.document().failure().is_none());
                        assert!(state.conflict().is_none());
                        assert!(!state.is_loading());
                        assert_eq!(state.document().pending_barrier_count(), 0);
                    })
                    .await
                    .unwrap();
            }
            for backend in [&backend_a, &backend_b] {
                let storage = backend.state.lock().unwrap();
                assert!(storage.loads.is_empty());
                assert!(storage.saves.is_empty());
                assert_eq!(storage.revision, 1);
                assert!(storage.bytes.is_none());
                assert!(!storage.closed);
            }
            drop(key);
            // Leave B open for its own owner; A rejects a close for B's session.
            drop(input_owner);
            owner_a.close().await.unwrap();
            owner_b.close().await.unwrap();
            store_a.shutdown().await.unwrap();
            store_b.shutdown().await.unwrap();
        }))
        .unwrap();
        for backend in [&backend_a, &backend_b] {
            let storage = backend.state.lock().unwrap();
            assert!(storage.closed);
            assert!(storage.loads.is_empty());
            assert!(storage.saves.is_empty());
        }
    }
}

// An unfinished rejected load still sends its cancellation on drop. That
// mismatched session must not disturb the destination's valid pending load.
#[test]
fn dropping_mismatched_key_load_preserves_live_destination_load() {
    let runtime = DeterministicRuntime::new();
    let backend_a = Memory::new();
    let backend_b = Memory::new();
    let (state_a, reducer_a) = SharedDocument::revisioned(7, backend_a.clone(), Binary);
    let (state_b, reducer_b) = SharedDocument::revisioned(23, backend_b.clone(), Binary);
    let session_a = reducer_a.session();
    let session_b = reducer_b.session();
    let store_a = Store::new(state_a, reducer_a, runtime.runtime());
    let store_b = Store::new(state_b, reducer_b, runtime.runtime());
    let owner_a = document_owner(&store_a, session_a);
    let owner_b = document_owner(&store_b, session_b.clone());
    let mismatched_owner = document_owner(&store_a, session_b);
    let key_a = owner_a.key(SharedKeyIdentity::new::<Binary>("valid-load", "binary"));
    let wrong_key =
        mismatched_owner.key(SharedKeyIdentity::new::<Binary>("wrong-session", "binary"));

    block_on(runtime.run(async {
        let context = || Context::from_waker(Waker::noop());
        let mut valid_load = Box::pin(key_a.load(SharedLoadContext::UserInitiated));
        assert!(valid_load.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend_a.state.lock().unwrap().loads.len(), 1);

        let mut wrong_load = Box::pin(wrong_key.load(SharedLoadContext::UserInitiated));
        assert!(wrong_load.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        // KeyLoad has been rejected, but the future has not consumed its reply.
        // Its unfinished cancellation guard sends KeyCancel to A with B's session.
        drop(wrong_load);
        runtime.run_until_stalled().unwrap();

        store_a
            .read(|state| {
                assert_eq!(*state.value(), 7);
                assert!(state.is_loading());
                assert!(state.load_error().is_none());
                assert_eq!(state.acknowledged_revision(), None);
            })
            .await
            .unwrap();
        assert!(valid_load.as_mut().poll(&mut context()).is_pending());
        for (backend, expected_loads) in [(&backend_a, 1), (&backend_b, 0)] {
            let storage = backend.state.lock().unwrap();
            assert_eq!(storage.loads.len(), expected_loads);
            assert_eq!(storage.revisioned_load_calls, expected_loads);
            assert_eq!(storage.revisioned_save_calls, 0);
            assert!(storage.saves.is_empty());
            assert_eq!(storage.revision, 1);
            assert!(storage.bytes.is_none());
            assert!(!storage.closed);
        }

        backend_a.complete(0, Ok(present(2, 99)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(valid_load.await.unwrap(), Some(99));
        for (store, value, acknowledged, backend_revision) in
            [(&store_a, 99, Some(0), Some(2)), (&store_b, 23, None, None)]
        {
            store
                .read(move |state| {
                    assert_eq!(*state.value(), value);
                    assert_eq!(state.revision(), 0);
                    assert_eq!(state.acknowledged_revision(), acknowledged);
                    assert_eq!(state.backend_revision().copied(), backend_revision);
                    assert!(!state.is_loading());
                    assert!(state.load_error().is_none());
                    assert!(state.document().failure().is_none());
                    assert!(state.conflict().is_none());
                    assert_eq!(state.document().pending_barrier_count(), 0);
                })
                .await
                .unwrap();
        }
        assert!(backend_a.state.lock().unwrap().loads.is_empty());
        assert!(backend_b.state.lock().unwrap().loads.is_empty());
        drop(wrong_key);
        // Leave B open for its own owner; A rejects a close for B's session.
        drop(mismatched_owner);
        drop(key_a);
        owner_a.close().await.unwrap();
        owner_b.close().await.unwrap();
        store_a.shutdown().await.unwrap();
        store_b.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn fresh_binding_survives_final_external_owner_drop_during_publication() {
    let runtime = DeterministicRuntime::new();
    let (_, interpreter) = SharedDocument::new(0, Memory::new(), Binary);
    block_on(interpreter.session().close()).unwrap();
    let backend = Memory::new();
    backend.external_write(7);
    let (state, resource) = SharedDocument::new(0, backend.clone(), Binary);
    let session = resource.session();
    drop(resource);
    let store = Store::new(state, interpreter, runtime.runtime());
    let last_owner = Arc::new(Mutex::new(None));
    let dropping = Arc::clone(&last_owner);
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32>| Some(action),
                |action| action,
            ),
        ),
        move |value: &u32| {
            if *value == 8 {
                drop(dropping.lock().unwrap().take());
            }
            *value
        },
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "last-fresh-owner",
        "binary",
    ));
    *last_owner.lock().unwrap() = Some(owner);
    block_on(runtime.run(async {
        let cache = SharedKeyCache::new();
        let shared = cache.shared(key.clone(), || 0).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        receipt.await.unwrap();
        assert!(last_owner.lock().unwrap().is_none());
        assert_eq!(shared.read(|value| *value).unwrap(), 8);
        assert_eq!(
            Binary
                .decode(backend.state.lock().unwrap().bytes.as_ref().unwrap())
                .unwrap(),
            8
        );
        assert!(
            key.load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        let (edit, receipt) = SharedDocumentAction::set_and_flush(99);
        let _ = store.send(edit).await.unwrap();
        let _ = receipt.await.unwrap_err();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// A dormant save must not acquire fresh admission or fabricate a receipt after shutdown.
#[test]
fn dormant_document_key_save_reports_ended_after_store_shutdown() {
    use rca_core::SharedKey;

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>("dormant-save", "binary"));

    run_document_session_contract(&runtime, async {
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);
        // Capture the live route now, but do not poll or admit the save.
        let mut saving = Box::pin(key.save(&99));
        store.shutdown().await.unwrap();

        let Poll::Ready(Err(error)) = saving
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("a dormant save must fail immediately after Store shutdown");
        };
        assert!(error.is_ended());
        assert!(!error.is_session());
        assert!(!error.is_full());
        assert!(!error.is_cancelled());
        assert!(error.error().is_none());
        assert!(error.source().is_none());
        drop(saving);
        owner.close().await.unwrap();
    });

    let storage = backend.state.lock().unwrap();
    assert!(storage.closed);
    assert!(storage.loads.is_empty());
    assert!(storage.saves.is_empty());
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (0, 0)
    );
}

#[test]
fn admitted_fresh_load_settles_after_final_external_owner_drop() {
    let runtime = DeterministicRuntime::new();
    let (_, interpreter) = SharedDocument::revisioned(0, Memory::new(), Binary);
    block_on(interpreter.session().close()).unwrap();
    let backend = Memory::new();
    let (state, resource) = SharedDocument::revisioned(0, backend.clone(), Binary);
    let session = resource.session();
    drop(resource);
    let store = Store::new(state, interpreter, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "last-fresh-load",
        "binary",
    ));
    block_on(runtime.run(async {
        let mut loading = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            loading
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        drop(owner);
        backend.complete(0, Ok(present(1, 8)));
        runtime.run_until_stalled().unwrap();
        assert!(matches!(
            loading
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop())),
            std::task::Poll::Ready(Ok(Some(8)))
        ));
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn admitted_document_receipts_are_aborted_after_real_session_close() {
    // Catches flush acknowledgement or a local edit after admission crosses closure.
    for editing in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::builder(state, reducer, runtime.runtime())
            .mailbox_capacity(1)
            .build()
            .unwrap();
        let owner = document_owner(&store, session.clone());
        let (action, mut receipt) = if editing {
            SharedDocumentAction::set_and_flush(99)
        } else {
            SharedDocumentAction::flush()
        };
        let admitted = store.try_send(action).unwrap();
        assert!(
            Pin::new(&mut receipt)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let (probe, mut probe_receipt) = SharedDocumentAction::set_and_flush(13);
        let full = store.try_send(probe).unwrap_err();
        assert!(full.is_full());
        assert!(!full.is_store_stopped());
        drop(full.into_action());
        assert!(matches!(
            Pin::new(&mut probe_receipt).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(ReceiptError::Abandoned))
        ));
        let mut close = Box::pin(session.close());
        assert!(matches!(
            close.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        drop(close);
        {
            let storage = backend.state.lock().unwrap();
            assert!(storage.closed);
            assert_eq!(
                (storage.revisioned_load_calls, storage.revisioned_save_calls),
                (0, 0)
            );
            assert!(storage.loads.is_empty());
            assert!(storage.saves.is_empty());
        };
        block_on(runtime.run(async {
            admitted.finish().await.unwrap().finish().await;
            assert!(matches!(
                Pin::new(&mut receipt).poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Err(ReceiptError::Aborted))
            ));
            store
                .read(|state| {
                    assert_eq!(
                        (
                            *state.value(),
                            state.revision(),
                            state.acknowledged_revision()
                        ),
                        (7, 0, None)
                    );
                    assert!(state.backend_revision().is_none());
                    assert!(!state.is_loading());
                    assert!(state.load_error().is_none());
                    assert!(state.document().failure().is_none());
                    assert!(state.conflict().is_none());
                    assert_eq!(state.document().pending_barrier_count(), 0);
                })
                .await
                .unwrap();
            // Keep the correctly paired owner alive through the rejected reduction.
            drop(owner);
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        let storage = backend.state.lock().unwrap();
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (0, 0)
        );
        assert!(storage.loads.is_empty());
        assert!(storage.saves.is_empty());
        assert_eq!(storage.revision, 1);
        assert!(storage.bytes.is_none());
        drop(storage);
        block_on(runtime.drain_deadlines(0)).unwrap();
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "paired admitted load/save closure cases preserve exact recovery and ownership checks"
)]
fn admitted_document_keys_recover_exact_errors_after_real_session_close() {
    use rca_core::SharedKey;

    // Catches late provider work or loss of the original aborted save receipt cause.
    for saving in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::builder(state, reducer, runtime.runtime())
            .mailbox_capacity(1)
            .build()
            .unwrap();
        let owner = document_owner(&store, session.clone());
        let key = owner.key(SharedKeyIdentity::new::<Binary>(
            "admitted-closed",
            "binary",
        ));
        let mut command = Box::pin(async {
            if saving {
                key.save(&99).await.map(|()| None)
            } else {
                key.load(SharedLoadContext::UserInitiated).await
            }
        });
        assert!(
            command
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let (probe, mut probe_receipt) = SharedDocumentAction::set_and_flush(13);
        let full = store.try_send(probe).unwrap_err();
        assert!(full.is_full());
        assert!(!full.is_store_stopped());
        drop(full.into_action());
        assert!(matches!(
            Pin::new(&mut probe_receipt).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(ReceiptError::Abandoned))
        ));
        let mut close = Box::pin(session.close());
        assert!(matches!(
            close.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(()))
        ));
        drop(close);
        {
            let storage = backend.state.lock().unwrap();
            assert!(storage.closed);
            assert_eq!(
                (storage.revisioned_load_calls, storage.revisioned_save_calls),
                (0, 0)
            );
            assert!(storage.loads.is_empty());
            assert!(storage.saves.is_empty());
        };
        runtime.run_until_stalled().unwrap();
        let Poll::Ready(Err(error)) = command
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("admitted key work must settle after closed-session reduction");
        };
        assert!(!error.is_ended());
        assert!(!error.is_full());
        assert!(!error.is_cancelled());
        if saving {
            assert!(!error.is_session());
            assert_eq!(format!("{error:?}"), "DocumentKeyError { kind: Save, .. }");
            let cause = error
                .error()
                .unwrap()
                .downcast_ref::<ReceiptError>()
                .unwrap();
            assert!(matches!(cause, ReceiptError::Aborted));
            assert!(std::ptr::eq(
                cause,
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<ReceiptError>()
                    .unwrap()
            ));
        } else {
            assert!(error.is_session());
            assert_eq!(
                format!("{error:?}"),
                "DocumentKeyError { kind: Closed, .. }"
            );
            assert!(error.error().is_none());
            assert!(error.source().is_none());
        }
        drop(command);
        block_on(runtime.run(async {
            store
                .read(|state| {
                    assert_eq!(
                        (
                            *state.value(),
                            state.revision(),
                            state.acknowledged_revision()
                        ),
                        (7, 0, None)
                    );
                    assert!(state.backend_revision().is_none());
                    assert!(!state.is_loading());
                    assert!(state.load_error().is_none());
                    assert!(state.document().failure().is_none());
                    assert!(state.conflict().is_none());
                    assert_eq!(state.document().pending_barrier_count(), 0);
                })
                .await
                .unwrap();
            assert!(owner.subscription_statuses(&key).is_empty());
            drop(owner);
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        let storage = backend.state.lock().unwrap();
        assert_eq!(
            (storage.revisioned_load_calls, storage.revisioned_save_calls),
            (0, 0)
        );
        assert!(storage.loads.is_empty());
        assert!(storage.saves.is_empty());
        assert_eq!(storage.revision, 1);
        assert!(storage.bytes.is_none());
        drop(storage);
        block_on(runtime.drain_deadlines(0)).unwrap();
    }
}

// A document close fences keyed reloads without prematurely closing its session.
#[test]
fn closed_document_rejects_keyed_reload_without_reopening_storage() {
    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "closed-document-reload",
        "binary",
    ));

    run_document_session_contract(&runtime, async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (close, receipt) = SharedDocumentAction::close();
        let _ = store.send(close).await.unwrap();
        let outcome = receipt.await.unwrap();
        assert_eq!((outcome.revision, outcome.closing), (0, true));
        assert!(!backend.state.lock().unwrap().closed);

        let mut loading = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            loading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let error = loading.await.unwrap_err();
        assert!(error.is_session());
        assert!(!error.is_ended() && !error.is_full());
        assert_eq!(
            error.to_string().lines().next(),
            Some("document key Closed failed")
        );
        assert!(error.error().is_none() && error.source().is_none());
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.backend_revision().copied(),
                    state.document().is_closing(),
                    state.document().is_closed(),
                    state.is_loading(),
                ))
                .await
                .unwrap(),
            (7, 0, Some(0), Some(1), true, true, false)
        );
        {
            let storage = backend.state.lock().unwrap();
            assert!(!storage.closed);
            assert!(storage.loads.is_empty() && storage.saves.is_empty());
            assert_eq!(
                (storage.revisioned_load_calls, storage.revisioned_save_calls),
                (1, 0)
            );
        };

        owner.close().await.unwrap();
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
