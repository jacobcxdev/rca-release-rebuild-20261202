//! Checks backend failures, conflict evidence, and persistence receipts.

use super::*;

/// Fails encoding with a typed cause while retaining the normal decoder.
struct EncodeFailure;

impl Codec<u32> for EncodeFailure {
    type Error = StorageError;

    fn encode(&self, _: &u32) -> Result<Vec<u8>, StorageError> {
        Err(StorageError(92))
    }

    fn decode(&self, bytes: &[u8]) -> Result<u32, StorageError> {
        Binary.decode(bytes)
    }
}

#[test]
fn action_diagnostics_retain_private_edits_until_abandonment() {
    use std::cell::RefCell;
    use std::rc::Rc;

    /// Records destruction without requiring `Clone` or exposing its value through `Debug`.
    struct PrivateValue(&'static str, Rc<RefCell<Vec<&'static str>>>);
    /// Keeps action construction independent of revision `Clone` and `Debug` bounds.
    struct PrivateRevision;

    impl Drop for PrivateValue {
        fn drop(&mut self) {
            self.1.borrow_mut().push(self.0);
        }
    }

    let released = Rc::new(RefCell::new(Vec::new()));
    let (action, mut receipt) =
        SharedDocumentAction::<PrivateValue, PrivateRevision>::set_and_flush(PrivateValue(
            "sensitive-document-account-4821",
            Rc::clone(&released),
        ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut receipt).poll(&mut cx).is_pending());

    let diagnostic = format!("{action:?}");
    assert!(diagnostic.starts_with("SharedDocumentAction"));
    assert!(!diagnostic.contains("sensitive-document-account-4821"));
    assert!(released.borrow().is_empty());
    assert!(Pin::new(&mut receipt).poll(&mut cx).is_pending());

    drop(action);
    assert_eq!(
        released.borrow().as_slice(),
        &["sensitive-document-account-4821"]
    );
    assert!(matches!(
        Pin::new(&mut receipt).poll(&mut cx),
        Poll::Ready(Err(ReceiptError::Abandoned))
    ));
}

#[test]
fn initial_plain_load_failures_preserve_seed_and_cause() {
    for provider_failure in [true, false] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        {
            let mut storage = backend.state.lock().unwrap();
            storage.closed = provider_failure;
            if !provider_failure {
                storage.bytes = Some(vec![99]);
            }
        };
        let (state, reducer) = SharedDocument::new(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();

            store
                .read(move |state| {
                    let failure = state.load_error().unwrap();
                    let source = failure.source().unwrap();
                    assert_eq!(
                        failure.operation(),
                        if provider_failure {
                            Operation::Load
                        } else {
                            Operation::Decode
                        }
                    );
                    assert_eq!(failure.revision(), None);
                    let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                    assert_eq!(cause.0, if provider_failure { 4 } else { 2 });
                    assert!(std::ptr::eq(
                        cause,
                        source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(*state.value(), 7);
                    assert_eq!(state.revision(), 0);
                    assert_eq!(state.acknowledged_revision(), None);
                    assert!(state.backend_revision().is_none());
                    assert!(state.conflict().is_none());
                    assert!(!state.is_loading());
                })
                .await
                .unwrap();
            assert!(backend.state.lock().unwrap().loads.is_empty());
            assert!(backend.state.lock().unwrap().saves.is_empty());
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        block_on(session.close()).unwrap();
    }
}

#[test]
fn plain_save_failures_retain_unacknowledged_edit() {
    for encode_failure in [true, false] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        backend.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
        let (state, reducer) = if encode_failure {
            SharedDocument::new(7, backend.clone(), EncodeFailure)
        } else {
            SharedDocument::new(7, backend.clone(), Binary)
        };
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();

            assert_eq!(
                store
                    .read(SharedDocumentState::acknowledged_revision)
                    .await
                    .unwrap(),
                Some(0)
            );
            if !encode_failure {
                backend.state.lock().unwrap().closed = true;
            }
            let (action, receipt) = SharedDocumentAction::set_and_flush(8);
            let _ = store.send(action).await.unwrap();
            runtime.run_until_stalled().unwrap();

            // Keep the bounded reply unread through completion and a second drain.
            runtime.run_until_stalled().unwrap();
            runtime.run_until_stalled().unwrap();
            let error = receipt.await.unwrap_err();
            let ReceiptError::Persistence(receipt_failure) = &error else {
                panic!("expected persistence failure");
            };
            assert!(std::ptr::eq(
                receipt_failure,
                error.source().unwrap().downcast_ref::<Failure>().unwrap()
            ));
            let receipt_failure = receipt_failure.clone();
            store
                .read(move |state| {
                    let failure = state.document().failure().unwrap();
                    let source = failure.source().unwrap();
                    let receipt_source = receipt_failure.source().unwrap();
                    assert_eq!(
                        failure.operation(),
                        if encode_failure {
                            Operation::Encode
                        } else {
                            Operation::Save
                        }
                    );
                    assert_eq!(failure.revision(), Some(1));
                    let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                    assert_eq!(cause.0, if encode_failure { 92 } else { 4 });
                    assert!(std::ptr::eq(
                        cause,
                        source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(receipt_failure.operation(), failure.operation());
                    assert_eq!(receipt_failure.revision(), failure.revision());
                    assert!(std::ptr::eq(
                        cause,
                        receipt_failure
                            .error()
                            .downcast_ref::<StorageError>()
                            .unwrap()
                    ));
                    assert!(std::ptr::eq(
                        cause,
                        receipt_source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(*state.value(), 8);
                    assert_eq!(state.revision(), 1);
                    assert_eq!(state.acknowledged_revision(), Some(0));
                    assert!(state.backend_revision().is_none());
                    assert_eq!(state.document().pending_barrier_count(), 0);
                })
                .await
                .unwrap();
            {
                let storage = backend.state.lock().unwrap();
                assert_eq!(storage.revision, 1);
                assert_eq!(storage.bytes, Some(7_u32.to_le_bytes().to_vec()));
                assert!(storage.loads.is_empty());
                assert!(storage.saves.is_empty());
            };
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        block_on(session.close()).unwrap();
    }
}

#[test]
fn initial_revisioned_load_failures_preserve_seed_and_cause() {
    for provider_failure in [true, false] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();

        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
            assert!(store.read(SharedDocumentState::is_loading).await.unwrap());
            backend.complete(
                0,
                if provider_failure {
                    Err(StorageError(91))
                } else {
                    Ok(BackendSnapshot {
                        revision: 3,
                        bytes: Some(vec![99]),
                    })
                },
            );
            runtime.run_until_stalled().unwrap();
            store
                .read(move |state| {
                    let failure = state.load_error().unwrap();
                    let source = failure.source().unwrap();
                    assert_eq!(
                        failure.operation(),
                        if provider_failure {
                            Operation::Load
                        } else {
                            Operation::Decode
                        }
                    );
                    assert_eq!(failure.revision(), None);
                    let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                    assert_eq!(cause.0, if provider_failure { 91 } else { 2 });
                    assert!(std::ptr::eq(
                        cause,
                        source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(*state.value(), 7);
                    assert_eq!(state.revision(), 0);
                    assert_eq!(state.acknowledged_revision(), None);
                    assert!(state.backend_revision().is_none());
                    assert!(state.conflict().is_none());
                    assert!(!state.is_loading());
                })
                .await
                .unwrap();
            assert!(backend.state.lock().unwrap().loads.is_empty());
            assert!(backend.state.lock().unwrap().saves.is_empty());
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        block_on(session.close()).unwrap();
    }
}

#[test]
fn revisioned_save_failures_retain_unacknowledged_edit() {
    for (encode_failure, operation, code) in
        [(true, Operation::Encode, 92), (false, Operation::Save, 93)]
    {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        backend.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
        let (state, reducer) = if encode_failure {
            SharedDocument::revisioned(7, backend.clone(), EncodeFailure)
        } else {
            SharedDocument::revisioned(7, backend.clone(), Binary)
        };
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let context = || Context::from_waker(Waker::noop());
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
            backend.complete(0, Ok(present(1, 7)));
            runtime.run_until_stalled().unwrap();
            store
                .read(|state| assert_eq!(state.acknowledged_revision(), Some(0)))
                .await
                .unwrap();

            let (action, mut receipt) = SharedDocumentAction::set_and_flush(8);
            let _ = store.send(action).await.unwrap();
            runtime.run_until_stalled().unwrap();
            if encode_failure {
                assert!(backend.state.lock().unwrap().saves.is_empty());
            } else {
                assert!(Pin::new(&mut receipt).poll(&mut context()).is_pending());
                let save = {
                    let mut storage = backend.state.lock().unwrap();
                    assert_eq!(storage.saves.len(), 1);
                    let save = storage.saves.pop_front().unwrap();
                    assert_eq!(save.expected, 1);
                    assert_eq!(save.bytes, 8_u32.to_le_bytes());
                    save
                };
                save.completion.complete(Err(StorageError(93))).unwrap();
                let _ = backend.changed.try_send(());
            }
            // Keep the bounded reply unread through completion and a second drain.
            runtime.run_until_stalled().unwrap();
            runtime.run_until_stalled().unwrap();
            let error = receipt.await.unwrap_err();
            let ReceiptError::Persistence(receipt_failure) = &error else {
                panic!("expected persistence failure");
            };
            assert!(std::ptr::eq(
                receipt_failure,
                error.source().unwrap().downcast_ref::<Failure>().unwrap()
            ));
            let receipt_failure = receipt_failure.clone();
            store
                .read(move |state| {
                    let failure = state.document().failure().unwrap();
                    let source = failure.source().unwrap();
                    let receipt_source = receipt_failure.source().unwrap();
                    assert_eq!(failure.operation(), operation);
                    assert_eq!(failure.revision(), Some(1));
                    let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                    assert_eq!(cause.0, code);
                    assert!(std::ptr::eq(
                        cause,
                        source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(receipt_failure.operation(), failure.operation());
                    assert_eq!(receipt_failure.revision(), failure.revision());
                    assert!(std::ptr::eq(
                        cause,
                        receipt_failure
                            .error()
                            .downcast_ref::<StorageError>()
                            .unwrap()
                    ));
                    assert!(std::ptr::eq(
                        cause,
                        receipt_source.downcast_ref::<StorageError>().unwrap()
                    ));
                    assert_eq!(*state.value(), 8);
                    assert_eq!(state.revision(), 1);
                    assert_eq!(state.acknowledged_revision(), Some(0));
                    assert_eq!(state.backend_revision(), Some(&1));
                    assert_eq!(state.document().pending_barrier_count(), 0);
                })
                .await
                .unwrap();
            {
                let storage = backend.state.lock().unwrap();
                assert_eq!(storage.revision, 1);
                assert_eq!(storage.bytes, Some(7_u32.to_le_bytes().to_vec()));
                assert!(storage.loads.is_empty());
                assert!(storage.saves.is_empty());
            };
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        block_on(session.close()).unwrap();
    }
}

// Unavailable barriers must reject their receipt without editing, writing or fencing later work.
#[test]
fn unloaded_and_loading_shared_document_barriers_are_rejected_without_fencing() {
    for loading in [false, true] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let session = reducer.session();
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            if loading {
                let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
                runtime.run_until_stalled().unwrap();
            }
            for (action, receipt) in [
                SharedDocumentAction::set_and_flush(99),
                SharedDocumentAction::flush(),
                SharedDocumentAction::close(),
            ] {
                let _ = store.send(action).await.unwrap();
                runtime.run_until_stalled().unwrap();
                assert!(matches!(receipt.await, Err(ReceiptError::NotLoaded)));
                store
                    .read(move |state| {
                        assert_eq!(*state.value(), 7);
                        assert_eq!(state.revision(), 0);
                        assert_eq!(state.acknowledged_revision(), None);
                        assert_eq!(state.backend_revision(), None);
                        assert_eq!(state.is_loading(), loading);
                        assert_eq!(state.document().pending_barrier_count(), 0);
                        assert!(!state.document().is_closing());
                    })
                    .await
                    .unwrap();
                let storage = backend.state.lock().unwrap();
                assert_eq!(storage.revisioned_load_calls, usize::from(loading));
                assert_eq!(storage.loads.len(), usize::from(loading));
                assert_eq!(storage.revisioned_save_calls, 0);
                assert!(storage.saves.is_empty());
                assert_eq!(storage.revision, 1);
                assert_eq!(storage.bytes, None);
                assert!(!storage.closed);
            }

            if !loading {
                let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
                runtime.run_until_stalled().unwrap();
            }
            backend.complete(0, Ok(present(1, 7)));
            runtime.run_until_stalled().unwrap();
            let (edit, receipt) = SharedDocumentAction::set_and_flush(9);
            let _ = store.send(edit).await.unwrap();
            runtime.run_until_stalled().unwrap();
            {
                let storage = backend.state.lock().unwrap();
                assert_eq!(storage.revisioned_load_calls, 1);
                assert_eq!(storage.revisioned_save_calls, 1);
                assert_eq!(storage.saves.len(), 1);
                assert_eq!(storage.saves[0].expected, 1);
                assert_eq!(storage.saves[0].bytes, 9_u32.to_le_bytes());
            };
            backend.complete_save();
            runtime.run_until_stalled().unwrap();
            let acknowledgement = receipt.await.unwrap();
            assert_eq!(
                (acknowledgement.revision, acknowledgement.closing),
                (1, false)
            );
            assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
            {
                let storage = backend.state.lock().unwrap();
                assert_eq!(storage.revision, 2);
                assert_eq!(
                    storage.bytes.as_deref(),
                    Some(9_u32.to_le_bytes().as_slice())
                );
                assert!(storage.loads.is_empty());
                assert!(storage.saves.is_empty());
            };
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        block_on(session.close()).unwrap();
        assert!(backend.state.lock().unwrap().closed);
    }
}

// Catches save1 acknowledging a later local edit or the receipt capturing a
// separate, later flush action instead of the set-and-barrier action's revision.
#[test]
fn captured_save_acknowledges_only_its_revision_and_coalesces_the_latest_edit() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (first, first_receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(first).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (second, mut second_receipt) = SharedDocumentAction::set_and_flush(9);
        let _ = store.send(second).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (close, mut close_receipt) = SharedDocumentAction::close();
        let _ = store.send(close).await.unwrap();
        let (rejected, mut rejected_receipt) = SharedDocumentAction::set_and_flush(99);
        let _ = store.send(rejected).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(matches!(
            Pin::new(&mut rejected_receipt).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(ReceiptError::Closing))
        ));
        assert!(
            store
                .read(|state| state.document().is_closing())
                .await
                .unwrap()
        );
        assert_eq!(backend.state.lock().unwrap().saves.len(), 1);
        backend.complete_save();
        runtime.run_until_stalled().unwrap();
        assert_eq!(first_receipt.await.unwrap().revision, 1);
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (9, 2, Some(1))
        );
        assert!(
            std::pin::Pin::new(&mut second_receipt)
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        assert!(
            Pin::new(&mut close_receipt)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(backend.state.lock().unwrap().saves.len(), 1);
        backend.complete_save();
        runtime.run_until_stalled().unwrap();
        assert_eq!(second_receipt.await.unwrap().revision, 2);
        let Poll::Ready(Ok(outcome)) =
            Pin::new(&mut close_receipt).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("drained final save must resolve the close receipt");
        };
        assert_eq!((outcome.revision, outcome.closing), (2, true));
        assert_eq!(
            store
                .read(|state| (state.acknowledged_revision(), state.document().is_closed()))
                .await
                .unwrap(),
            (Some(2), true)
        );
        assert_eq!(
            backend.state.lock().unwrap().bytes,
            Some(9_u32.to_le_bytes().to_vec())
        );
        assert!(!backend.state.lock().unwrap().closed);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    runtime.run_until_stalled().unwrap();
    let mut closing = std::pin::pin!(session.close());
    assert!(matches!(
        closing
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(()))
    ));
    assert!(backend.state.lock().unwrap().closed);
}

// Catches value-equality echo suppression and ABA hiding an external revision.
#[test]
fn genuine_conflict_retains_local_value_and_exact_external_evidence() {
    for writes in [vec![8], vec![99, 7]] {
        let runtime = DeterministicRuntime::new();
        let backend = Memory::new();
        let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
        let store = Store::new(state, reducer, runtime.runtime());
        block_on(runtime.run(async {
            let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
            runtime.run_until_stalled().unwrap();
            backend.complete(0, Ok(present(1, 7)));
            runtime.run_until_stalled().unwrap();
            let (action, receipt) = SharedDocumentAction::set_and_flush(8);
            let _ = store.send(action).await.unwrap();
            runtime.run_until_stalled().unwrap();
            for value in &writes {
                backend.external_write(*value);
            }
            backend.complete_save();
            runtime.run_until_stalled().unwrap();
            let ReceiptError::Persistence(failure) = receipt.await.unwrap_err() else {
                panic!("the real comparison failure retains its persistence cause");
            };
            let cause = failure.error().downcast_ref::<ConflictDetected>().unwrap();
            assert_ne!(cause.to_string(), "");
            assert!(cause.source().is_none());
            let external = *writes.last().unwrap();
            assert_eq!(
                store
                    .read(|state| (
                        *state.value(),
                        state.revision(),
                        state.acknowledged_revision()
                    ))
                    .await
                    .unwrap(),
                (8, 1, Some(0))
            );
            assert_eq!(
                store
                    .read(|state| {
                        let conflict = state.conflict().unwrap();
                        // Debug must not expose the retained bytes, value or revision.
                        assert_eq!(format!("{conflict:?}"), "SharedConflict { .. }");
                        (
                            conflict.revision().to_owned(),
                            conflict.bytes().map(<[u8]>::to_vec),
                            conflict.value().copied(),
                        )
                    })
                    .await
                    .unwrap(),
                (
                    1 + writes.len() as u64,
                    Some(external.to_le_bytes().to_vec()),
                    Some(external)
                )
            );
            assert!(backend.state.lock().unwrap().saves.is_empty());
            assert_eq!(
                backend.state.lock().unwrap().bytes,
                Some(external.to_le_bytes().to_vec())
            );
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        runtime.run_until_stalled().unwrap();
        block_on(backend.close()).unwrap();
    }
}

// A real save completion may trigger a parent abort before forwarding to its child.
#[test]
fn parent_abort_before_shared_save_completion_resolves_terminal_barriers() {
    /// Identifies the save completion that the parent must intercept before forwarding.
    enum ParentAction {
        /// Forwards normal document work without intercepting its reply.
        Forward(SharedDocumentAction<u32, u64>),
        /// Starts the edit whose completion must pass through `Saved`.
        Edit(SharedDocumentAction<u32, u64>),
        /// Aborts first, then presents the original completion to the document.
        Saved(SharedDocumentAction<u32, u64>),
    }
    /// Injects parent abort immediately before reducing a genuine save completion.
    struct AbortBeforeSave(SharedDocument<u32, u64>);
    impl Reducer for AbortBeforeSave {
        type State = SharedDocumentState<u32, u64>;
        type Action = ParentAction;
        fn reduce(
            &mut self,
            state: &mut Self::State,
            action: &Self::Action,
            context: &mut ReduceContext<'_>,
        ) -> Effect<Self::Action> {
            match action {
                ParentAction::Forward(action) => self
                    .0
                    .reduce(state, action, context)
                    .map(ParentAction::Forward),
                ParentAction::Edit(action) => self
                    .0
                    .reduce(state, action, context)
                    .map(ParentAction::Saved),
                ParentAction::Saved(action) => {
                    let abort = self
                        .0
                        .reduce(state, &SharedDocumentAction::abort(), context);
                    let completion = self.0.reduce(state, action, context);
                    Effect::merge([abort, completion]).map(ParentAction::Forward)
                }
            }
        }
    }
    let runtime = DeterministicRuntime::with_step_budget(128);
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, AbortBeforeSave(reducer), runtime.runtime());
    block_on(runtime.run(async {
        let _ = store
            .send(ParentAction::Forward(SharedDocumentAction::reload()))
            .await
            .unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (edit, saved) = SharedDocumentAction::set_and_flush(61);
        let task = store.send(ParentAction::Edit(edit)).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (close, closed) = SharedDocumentAction::close();
        let _ = store.send(ParentAction::Forward(close)).await.unwrap();
        assert_eq!(backend.state.lock().unwrap().saves.len(), 1);
        backend.complete_save();
        runtime.run_until_stalled().unwrap();
        assert!(matches!(saved.await, Err(ReceiptError::Aborted)));
        assert!(matches!(closed.await, Err(ReceiptError::Aborted)));
        task.finish().await;
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.revision(),
                    state.acknowledged_revision(),
                    state.document().saving_revision(),
                    state.document().is_aborted(),
                    state.document().is_closing(),
                    state.document().is_closed(),
                    state.document().pending_barrier_count(),
                    state.backend_revision().copied(),
                ))
                .await
                .unwrap(),
            (61, 1, Some(0), None, true, true, false, 0, Some(1))
        );
        let (later, rejected) = SharedDocumentAction::set_and_flush(99);
        let _ = store.send(ParentAction::Forward(later)).await.unwrap();
        assert!(matches!(rejected.await, Err(ReceiptError::Aborted)));
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 61);
        session.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    runtime.run_until_stalled().unwrap();
    let storage = backend.state.lock().unwrap();
    assert_eq!(
        (storage.revision, storage.bytes.as_deref()),
        (2, Some(61_u32.to_le_bytes().as_slice()))
    );
    assert_eq!(
        (storage.revisioned_load_calls, storage.revisioned_save_calls),
        (1, 1)
    );
    assert!(storage.closed && storage.loads.is_empty() && storage.saves.is_empty());
}

// Catches returning old backend bytes to the cache while the document itself
// correctly retains a pending local edit. Backend identity, not equality, rules.
#[test]
fn pending_edit_same_revision_reload_returns_local_snapshot_without_acknowledging_it() {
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
    let key = owner.key(SharedKeyIdentity::new::<Binary>("pending-local", "binary"));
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
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(load.await.unwrap(), Some(8));
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, Some(0))
        );
        backend.complete_save();
        receipt.await.unwrap();
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches losing the external revision and raw bytes when decoding fails before
// the actor can preserve conflict evidence against a pending local revision.
#[test]
fn malformed_external_revision_retains_raw_conflict_and_typed_decode_failure() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(
            0,
            Ok(BackendSnapshot {
                revision: 3,
                bytes: Some(vec![99]),
            }),
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| {
                    let conflict = state.conflict().unwrap();
                    (
                        *state.value(),
                        *conflict.revision(),
                        conflict.bytes().unwrap().to_vec(),
                        conflict
                            .decode_error()
                            .unwrap()
                            .error()
                            .downcast_ref::<StorageError>()
                            .unwrap()
                            .0,
                    )
                })
                .await
                .unwrap(),
            (8, 3, vec![99], 2)
        );
        let _ = store.send(SharedDocumentAction::abort()).await.unwrap();
        assert!(matches!(receipt.await, Err(ReceiptError::Aborted)));
        backend.complete_save();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

#[test]
fn malformed_compare_save_conflict_retains_raw_evidence_and_local_edit() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    backend.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let context = || Context::from_waker(Waker::noop());
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (action, mut receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(action).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(Pin::new(&mut receipt).poll(&mut context()).is_pending());
        {
            let mut storage = backend.state.lock().unwrap();
            assert_eq!(storage.saves.len(), 1);
            assert_eq!(storage.saves[0].expected, 1);
            assert_eq!(storage.saves[0].bytes, 8_u32.to_le_bytes());
            storage.revision = 3;
            storage.bytes = Some(vec![99]);
        };
        backend.complete_save();
        // The receipt stays unread through completion and quiescence.
        runtime.run_until_stalled().unwrap();
        runtime.run_until_stalled().unwrap();
        let error = receipt.await.unwrap_err();
        let ReceiptError::Persistence(receipt_failure) = &error else {
            panic!("expected save conflict");
        };
        assert!(std::ptr::eq(
            receipt_failure,
            error.source().unwrap().downcast_ref::<Failure>().unwrap()
        ));
        let receipt_failure = receipt_failure.clone();
        store
            .read(move |state| {
                let failure = state.document().failure().unwrap();
                let source = failure.source().unwrap();
                let receipt_source = receipt_failure.source().unwrap();
                assert_eq!(failure.operation(), Operation::Save);
                assert_eq!(failure.revision(), Some(1));
                let cause = failure.error().downcast_ref::<ConflictDetected>().unwrap();
                assert!(std::ptr::eq(
                    cause,
                    source.downcast_ref::<ConflictDetected>().unwrap()
                ));
                assert_eq!(receipt_failure.operation(), Operation::Save);
                assert_eq!(receipt_failure.revision(), Some(1));
                assert!(std::ptr::eq(
                    cause,
                    receipt_failure
                        .error()
                        .downcast_ref::<ConflictDetected>()
                        .unwrap()
                ));
                assert!(std::ptr::eq(
                    cause,
                    receipt_source.downcast_ref::<ConflictDetected>().unwrap()
                ));
                let conflict = state.conflict().unwrap();
                assert_eq!(*conflict.revision(), 3);
                assert_eq!(conflict.bytes(), Some([99].as_slice()));
                assert_eq!(conflict.value(), None);
                let decode = conflict.decode_error().unwrap();
                assert_eq!(decode.operation(), Operation::Decode);
                assert_eq!(decode.revision(), Some(1));
                let decode_source = decode.source().unwrap();
                let decode_cause = decode.error().downcast_ref::<StorageError>().unwrap();
                assert_eq!(decode_cause.0, 2);
                assert!(std::ptr::eq(
                    decode_cause,
                    decode_source.downcast_ref::<StorageError>().unwrap()
                ));
                assert_eq!(*state.value(), 8);
                assert_eq!(state.revision(), 1);
                assert_eq!(state.acknowledged_revision(), Some(0));
                assert_eq!(state.backend_revision(), Some(&1));
                assert_eq!(state.document().pending_barrier_count(), 0);
            })
            .await
            .unwrap();
        {
            let storage = backend.state.lock().unwrap();
            assert_eq!(storage.revision, 3);
            assert_eq!(storage.bytes, Some(vec![99]));
            assert!(storage.loads.is_empty());
            assert!(storage.saves.is_empty());
        };
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

// A plain backend exposes no revision identity, even while its save is pending.
// Reloading old bytes must finish without overwriting or acknowledging the edit.
#[test]
fn pending_plain_save_does_not_defer_an_unrevisioned_reload() {
    /// Delays plain saves using the fixture queue without exposing revision identity.
    struct QueuedPlainSave(Memory);
    impl Backend for QueuedPlainSave {
        type Error = StorageError;

        async fn load(&self) -> Result<Option<Vec<u8>>, StorageError> {
            self.0.load().await
        }

        async fn save(&self, bytes: Vec<u8>) -> Result<(), StorageError> {
            // Reuse the controlled I/O queue, but expose no revision to RCA.
            let expected = self.0.state.lock().unwrap().revision;
            match self.0.compare_and_save(expected, bytes).await? {
                CompareSave::Saved(_) => Ok(()),
                CompareSave::Conflict(_) => Err(StorageError(91)),
            }
        }
    }
    impl BackendSession for QueuedPlainSave {
        async fn close(&self) -> Result<(), StorageError> {
            self.0.close().await
        }
    }

    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    backend.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
    let (state, reducer) = SharedDocument::new(7, QueuedPlainSave(backend.clone()), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (edit, mut receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().saves.len(), 1);

        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        store
            .read(|state| {
                assert_eq!(*state.value(), 8);
                assert_eq!(state.revision(), 1);
                assert_eq!(state.acknowledged_revision(), Some(0));
                assert!(!state.is_loading());
                assert!(state.backend_revision().is_none());
                assert!(state.conflict().is_none());
                assert!(state.load_error().is_none());
            })
            .await
            .unwrap();
        assert!(
            Pin::new(&mut receipt)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(backend.state.lock().unwrap().saves.len(), 1);
        assert_eq!(
            backend.state.lock().unwrap().bytes,
            Some(7_u32.to_le_bytes().to_vec())
        );

        backend.complete_save();
        assert_eq!(receipt.await.unwrap().revision, 1);
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, Some(1))
        );
        session.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    let storage = backend.state.lock().unwrap();
    assert!(storage.closed && storage.loads.is_empty() && storage.saves.is_empty());
    assert_eq!(storage.bytes, Some(8_u32.to_le_bytes().to_vec()));
}

/// Transfers owned `Cell` values through the same four-byte format without `Sync`.
struct CellCodec;

impl Codec<std::cell::Cell<u32>> for CellCodec {
    type Error = StorageError;
    fn encode(&self, value: &std::cell::Cell<u32>) -> Result<Vec<u8>, StorageError> {
        Binary.encode(&value.get())
    }
    fn decode(&self, bytes: &[u8]) -> Result<std::cell::Cell<u32>, StorageError> {
        Binary.decode(bytes).map(std::cell::Cell::new)
    }
}

// Cell is Send and Clone but not Sync; plain and revisioned Documents and their
// actual typed keys must transfer owned values without requiring shared access.
#[test]
fn shared_document_accepts_send_non_sync_cell_values_through_reload_and_save() {
    use rca_core::SharedKey;
    /// A mutable owned value that is `Send` and `Clone`, but cannot be shared as `Sync`.
    type Value = std::cell::Cell<u32>;
    /// Makes the transfer bound part of compilation without requiring `Sync`.
    fn transferable<T: Send>() {}
    transferable::<SharedDocumentState<Value, u64>>();
    transferable::<SharedDocumentAction<Value, u64>>();
    transferable::<SharedDocument<Value, u64>>();
    transferable::<rca_persistence::DocumentKey<Value, u64>>();
    let _plain = SharedDocument::new(Value::new(3), Memory::new(), CellCodec);
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(Value::new(7), backend.clone(), CellCodec);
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
        |value: &Value| Value::new(value.get()),
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<CellCodec>("cell", "binary"));
    block_on(runtime.run(async {
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 11)));
        runtime.run_until_stalled().unwrap();
        assert_eq!(load.await.unwrap().unwrap().get(), 11);
        let value = Value::new(23);
        let mut save = Box::pin(key.save(&value));
        assert!(
            save.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        value.set(99);
        backend.complete_save();
        save.await.unwrap();
        assert_eq!(
            store
                .read(|state| (state.value().get(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (23, Some(1))
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn materialising_absence_updates_presence_only_after_the_actual_receipt() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>("presence", "binary"));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let mut constructing = Box::pin(cache.shared(key.clone(), || 7));
        assert!(
            constructing
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        backend.complete(
            0,
            Ok(BackendSnapshot {
                revision: 1,
                bytes: None,
            }),
        );
        runtime.run_until_stalled().unwrap();
        let shared = constructing.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(owner.subscription_statuses(&key)[0].is_absent());
        let (flush, receipt) = SharedDocumentAction::flush();
        let _ = store.send(flush).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(owner.subscription_statuses(&key)[0].is_absent());
        backend.complete_save();
        receipt.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(!owner.subscription_statuses(&key)[0].is_absent());
        assert_eq!(shared.read(|value| *value).unwrap(), 7);
        assert_eq!(
            store
                .read(SharedDocumentState::acknowledged_revision)
                .await
                .unwrap(),
            Some(0)
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}
