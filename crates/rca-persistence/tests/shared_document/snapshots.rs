//! Checks revisioned and plain snapshots against saves, absence, and recreation.

use super::*;

/// Rejects one-byte initial snapshots while retaining the producer's unfinished join.
///
/// Plain and revisioned callers share decode and ownership checks, not revision input.
fn malformed_snapshot_preserves_seed_and_join<R: Clone + Eq + Send + 'static>(
    construct: impl FnOnce(Memory) -> (SharedDocumentState<u32, R>, SharedDocument<u32, R>),
    revision: Option<R>,
) {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = construct(backend.clone());
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let (join_completion, join) = controlled_future();
    let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let mut endpoint = None;
    let subscription = owner
        .observe_snapshots::<StorageError, _, _, _>(|producer| {
            endpoint = Some(producer);
            (
                SharedUpdate::Present(BackendSnapshot {
                    revision,
                    bytes: Some(vec![99]),
                }),
                move || {
                    cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                },
                async move { join.await.map_err(|_cause| StorageError(71))? },
            )
        })
        .unwrap();
    let endpoint = endpoint.unwrap();
    block_on(runtime.run(async {
        let context = || Context::from_waker(Waker::noop());
        runtime.run_until_stalled().unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(backend.state.lock().unwrap().loads.is_empty());
        let status = subscription.status();
        let key_error = status.error().unwrap();
        let delivered = key_error
            .error()
            .unwrap()
            .downcast_ref::<Failure>()
            .unwrap();
        assert!(std::ptr::eq(
            delivered,
            key_error
                .source()
                .unwrap()
                .downcast_ref::<Failure>()
                .unwrap()
        ));
        let delivered = delivered.clone();
        store
            .read(move |state| {
                let failure = state.load_error().unwrap();
                let source = failure.source().unwrap();
                let delivered_source = delivered.source().unwrap();
                assert_eq!(failure.operation(), Operation::Decode);
                assert_eq!(failure.revision(), None);
                let cause = failure.error().downcast_ref::<StorageError>().unwrap();
                assert_eq!(cause.0, 2);
                assert!(std::ptr::eq(
                    cause,
                    source.downcast_ref::<StorageError>().unwrap()
                ));
                assert_eq!(delivered.operation(), Operation::Decode);
                assert_eq!(delivered.revision(), None);
                assert!(std::ptr::eq(
                    cause,
                    delivered.error().downcast_ref::<StorageError>().unwrap()
                ));
                assert!(std::ptr::eq(
                    cause,
                    delivered_source.downcast_ref::<StorageError>().unwrap()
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
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut closing = Box::pin(owner.close());
        assert!(closing.as_mut().poll(&mut context()).is_pending());
        runtime.run_until_stalled().unwrap();
        assert!(closing.as_mut().poll(&mut context()).is_pending());
        drop(closing);
        let mut resumed = Box::pin(session.close());
        assert!(resumed.as_mut().poll(&mut context()).is_pending());
        join_completion.complete(Ok(())).unwrap();
        resumed.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);
        assert!(backend.state.lock().unwrap().loads.is_empty());
        assert!(backend.state.lock().unwrap().saves.is_empty());
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    drop(endpoint);
}

#[test]
fn malformed_plain_snapshot_preserves_seed_and_join() {
    malformed_snapshot_preserves_seed_and_join(
        |backend| SharedDocument::new(7, backend, Binary),
        None,
    );
}

#[test]
fn malformed_revisioned_snapshot_preserves_seed_and_join() {
    malformed_snapshot_preserves_seed_and_join(
        |backend| SharedDocument::revisioned(7, backend, Binary),
        Some(3),
    );
}

/// Captures bytes and revisions when a read starts, not when it completes.
///
/// Its close future delegates to `Memory` and does not wait for captured reads.
/// Tests release captured reads before close. This fixture does not prove that
/// close waits for pending reads.
#[derive(Clone)]
struct CapturedRead {
    memory: Memory,
    reads: Arc<Mutex<VecDeque<CapturedReadCompletion>>>,
}

type CapturedReadCompletion = (BackendSnapshot<u64>, Completion<BackendSnapshot<u64>>);

impl CapturedRead {
    fn new() -> Self {
        let memory = Memory::new();
        memory.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
        Self {
            memory,
            reads: Arc::new(Mutex::new(VecDeque::new())),
        }
    }
    async fn read(&self) -> BackendSnapshot<u64> {
        let (completion, future) = controlled_future();
        let snapshot = {
            let state = self.memory.state.lock().unwrap();
            BackendSnapshot {
                revision: state.revision,
                bytes: state.bytes.clone(),
            }
        };
        self.reads.lock().unwrap().push_back((snapshot, completion));
        future.await.unwrap()
    }
    fn release(&self) {
        let (snapshot, completion) = self.reads.lock().unwrap().pop_front().unwrap();
        let _ = completion.complete(snapshot);
    }
}

impl Backend for CapturedRead {
    type Error = StorageError;
    async fn load(&self) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.read().await.bytes)
    }
    async fn save(&self, bytes: Vec<u8>) -> Result<(), StorageError> {
        self.memory.save(bytes).await
    }
}

impl BackendSession for CapturedRead {
    async fn close(&self) -> Result<(), StorageError> {
        self.memory.close().await
    }
}

impl RevisionBackend for CapturedRead {
    type Revision = u64;
    async fn load_revisioned(&self) -> Result<BackendSnapshot<u64>, StorageError> {
        Ok(self.read().await)
    }
    async fn compare_and_save(
        &self,
        expected: u64,
        bytes: Vec<u8>,
    ) -> Result<CompareSave<u64>, StorageError> {
        self.memory.compare_and_save(expected, bytes).await
    }
}

fn acknowledged_save_beats_captured_read<R: Clone + Eq + Send + 'static>(
    construct: impl FnOnce(CapturedRead) -> (SharedDocumentState<u32, R>, SharedDocument<u32, R>),
    revisioned: bool,
) {
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = construct(backend.clone());
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        if revisioned {
            backend.memory.complete_save();
        }
        receipt.await.unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, Some(1))
        );
        let (flush, receipt) = SharedDocumentAction::flush();
        let _ = store.send(flush).await.unwrap();
        receipt.await.unwrap();
        assert_eq!(
            Binary
                .decode(backend.memory.state.lock().unwrap().bytes.as_ref().unwrap())
                .unwrap(),
            8
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

#[test]
fn acknowledged_revisioned_save_cannot_be_rolled_back_by_a_pre_save_read() {
    acknowledged_save_beats_captured_read(
        |backend| SharedDocument::revisioned(0, backend, Binary),
        true,
    );
}

#[test]
fn acknowledged_plain_save_cannot_be_rolled_back_by_a_pre_save_read() {
    acknowledged_save_beats_captured_read(|backend| SharedDocument::new(0, backend, Binary), false);
}

fn absence_then_recreation<R: Clone + Eq + Send + 'static>(
    construct: impl FnOnce(CapturedRead) -> (SharedDocumentState<u32, R>, SharedDocument<u32, R>),
    revisioned: bool,
) {
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = construct(backend.clone());
    assert!(state.backend_revision().is_none());
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| state.backend_revision().is_some())
                .await
                .unwrap(),
            revisioned
        );
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        if revisioned {
            backend.memory.complete_save();
        }
        receipt.await.unwrap();
        assert_eq!(
            store
                .read(|state| state.backend_revision().is_some())
                .await
                .unwrap(),
            revisioned
        );
        {
            let mut storage = backend.memory.state.lock().unwrap();
            storage.revision += 1;
            storage.bytes = None;
        };
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, None)
        );
        backend.memory.external_write(9);
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.conflict().is_none()))
                .await
                .unwrap(),
            (9, true)
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

#[test]
fn revisioned_delete_then_recreate_does_not_invent_a_local_edit() {
    absence_then_recreation(
        |backend| SharedDocument::revisioned(0, backend, Binary),
        true,
    );
}

#[test]
fn plain_delete_then_recreate_does_not_invent_a_local_edit() {
    absence_then_recreation(|backend| SharedDocument::new(0, backend, Binary), false);
}

#[test]
fn producer_own_write_echo_waits_for_matching_acknowledgement() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (ack, result) = backend.commit_save();
        let subscription = owner
            .observe_changes::<StorageError, _, _, _>(|_| {
                (SharedUpdate::Present(()), || {}, std::future::ready(Ok(())))
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(2, 8)));
        runtime.run_until_stalled().unwrap();
        assert!(subscription.status().is_active());
        assert!(subscription.status().error().is_none());
        ack.complete(Ok(result)).unwrap();
        receipt.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(subscription.status().is_active());
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.acknowledged_revision(),
                    state.conflict().is_none()
                ))
                .await
                .unwrap(),
            (8, Some(1), true)
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn captured_snapshot_bridge_delivers_initial_before_synchronous_latest() {
    struct Recording(Arc<Mutex<Vec<u32>>>);
    impl Codec<u32> for Recording {
        type Error = StorageError;
        fn encode(&self, value: &u32) -> Result<Vec<u8>, StorageError> {
            Binary.encode(value)
        }
        fn decode(&self, bytes: &[u8]) -> Result<u32, StorageError> {
            let value = Binary.decode(bytes)?;
            self.0.lock().unwrap().push(value);
            Ok(value)
        }
    }
    let runtime = DeterministicRuntime::new();
    let decoded = Arc::new(Mutex::new(Vec::new()));
    let backend = Memory::new();
    let (state, reducer) =
        SharedDocument::revisioned(0, backend.clone(), Recording(Arc::clone(&decoded)));
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let guard = owner
        .observe_snapshots::<StorageError, _, _, _>(|producer| {
            let initial = BackendSnapshot {
                revision: Some(1),
                bytes: Some(7_u32.to_le_bytes().to_vec()),
            };
            backend.external_write(9);
            producer
                .publish(SharedUpdate::Present(BackendSnapshot {
                    revision: Some(2),
                    bytes: Some(9_u32.to_le_bytes().to_vec()),
                }))
                .unwrap();
            (
                SharedUpdate::Present(initial),
                || {},
                std::future::ready(Ok(())),
            )
        })
        .unwrap();
    block_on(runtime.run(async {
        runtime.run_until_stalled().unwrap();
        assert_eq!(*decoded.lock().unwrap(), vec![7, 9]);
        assert_eq!(
            store
                .read(|state| (*state.value(), state.backend_revision().copied()))
                .await
                .unwrap(),
            (9, Some(2))
        );
        assert!(guard.status().is_active());
        assert!(backend.state.lock().unwrap().loads.is_empty());
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn external_snapshot_survives_captured_ack_and_the_next_coalesced_save() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(1, 7)));
        runtime.run_until_stalled().unwrap();
        let (first, first_receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(first).await.unwrap();
        runtime.run_until_stalled().unwrap();
        let (ack, result) = backend.commit_save();
        let (second, second_receipt) = SharedDocumentAction::set_and_flush(9);
        let _ = store.send(second).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.external_write(77);
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(3, 77)));
        runtime.run_until_stalled().unwrap();
        ack.complete(Ok(result)).unwrap();
        first_receipt.await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.acknowledged_revision(),
                    *state.conflict().unwrap().revision(),
                    *state.conflict().unwrap().value().unwrap()
                ))
                .await
                .unwrap(),
            (9, Some(1), 3, 77)
        );
        backend.complete_save();
        let _ = second_receipt.await.unwrap_err();
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.acknowledged_revision(),
                    *state.conflict().unwrap().revision(),
                    *state.conflict().unwrap().value().unwrap()
                ))
                .await
                .unwrap(),
            (9, Some(1), 3, 77)
        );
        assert_eq!(
            Binary
                .decode(backend.state.lock().unwrap().bytes.as_ref().unwrap())
                .unwrap(),
            77
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn plain_snapshot_initial_absence_is_observed_before_buffered_recreation() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    backend.state.lock().unwrap().bytes = Some(7_u32.to_le_bytes().to_vec());
    let (state, reducer) = SharedDocument::new(7, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let route = store.scope(
        StatePath::new(|state: &SharedDocumentState<u32>| state, |state| state),
        ActionPath::new(
            |action: &SharedDocumentAction<u32>| Some(action),
            |action| action,
        ),
    );
    let observed = Arc::new(Mutex::new(Vec::new()));
    let key_slot = Arc::new(Mutex::new(None));
    let owner = Arc::new_cyclic(|weak: &std::sync::Weak<SharedDocumentOwner<u32>>| {
        let weak = std::sync::Weak::clone(weak);
        let slot = Arc::clone(&key_slot);
        let observations = Arc::clone(&observed);
        SharedDocumentOwner::new(
            route,
            move |value: &u32| {
                if *value == 9
                    && let Some(key) = slot.lock().unwrap().as_ref()
                {
                    observations
                        .lock()
                        .unwrap()
                        .push(weak.upgrade().unwrap().subscription_statuses(key)[0].is_absent());
                }
                *value
            },
            session,
        )
    });
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "plain-snapshot-absence",
        "binary",
    ));
    let cache = SharedKeyCache::new();
    block_on(runtime.run(async {
        let shared = cache.shared(key.clone(), || 0).await.unwrap();
        runtime.run_until_stalled().unwrap();
        *key_slot.lock().unwrap() = Some(key.clone());
        backend.state.lock().unwrap().bytes = None;
        let guard = owner
            .observe_snapshots::<StorageError, _, _, _>(|producer| {
                let initial = BackendSnapshot {
                    revision: None,
                    bytes: backend.state.lock().unwrap().bytes.clone(),
                };
                backend.external_write(9);
                producer
                    .publish(SharedUpdate::Present(BackendSnapshot {
                        revision: None,
                        bytes: Some(9_u32.to_le_bytes().to_vec()),
                    }))
                    .unwrap();
                (
                    SharedUpdate::Present(initial),
                    || {},
                    std::future::ready(Ok(())),
                )
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(observed.lock().unwrap().first().copied(), Some(true));
        assert_eq!(shared.read(|value| *value).unwrap(), 9);
        assert!(!owner.subscription_statuses(&key)[0].is_absent());
        assert!(guard.status().is_active());
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

fn captured_registration_cannot_undo_save<R: Clone + Eq + Send + 'static>(
    construct: impl FnOnce(CapturedRead) -> (SharedDocumentState<u32, R>, SharedDocument<u32, R>),
    revision: Option<R>,
    revisioned: bool,
    buffered: bool,
) {
    use std::time::Duration;

    // Only a deadlock guard: channel acknowledgements determine the schedule.
    const DEADLOCK_GUARD: Duration = Duration::from_secs(10);
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = construct(backend.clone());
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, R>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, R>| Some(action),
                |action| action,
            ),
        ),
        |value: &u32| *value,
        session.clone(),
    );
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        let (captured, captured_rx) = std::sync::mpsc::channel();
        let (resume, resume_rx) = std::sync::mpsc::channel();
        let (registered, registered_rx) = std::sync::mpsc::channel();
        let registration = std::thread::spawn(move || {
            let result = owner.observe_snapshots::<StorageError, _, _, _>(|producer| {
                let snapshot = BackendSnapshot {
                    revision,
                    bytes: Some(7_u32.to_le_bytes().to_vec()),
                };
                if buffered {
                    producer
                        .publish(SharedUpdate::Present(snapshot.clone()))
                        .unwrap_or_else(|_| panic!("live producer accepts buffered snapshot"));
                }
                captured.send(()).unwrap();
                resume_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                (
                    SharedUpdate::Present(snapshot),
                    || {},
                    std::future::ready(Ok(())),
                )
            });
            drop(owner);
            registered.send(()).unwrap();
            result
        });
        captured_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        if revisioned {
            backend.memory.complete_save();
        }
        receipt.await.unwrap();
        resume.send(()).unwrap();
        registered_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
        let guard = registration.join().unwrap().unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, Some(1))
        );
        // An ambiguous capture may require a real current read, including the
        // separately buffered latest slot. Complete only actually started I/O.
        let revalidations = if buffered { 2 } else { 1 };
        for _ in 0..revalidations {
            assert!(!backend.reads.lock().unwrap().is_empty());
            backend.release();
            runtime.run_until_stalled().unwrap();
            assert_eq!(store.read(|state| *state.value()).await.unwrap(), 8);
        }
        assert!(backend.reads.lock().unwrap().is_empty());
        assert!(guard.status().is_active());
        let (flush, receipt) = SharedDocumentAction::flush();
        let _ = store.send(flush).await.unwrap();
        receipt.await.unwrap();
        assert_eq!(
            Binary
                .decode(backend.memory.state.lock().unwrap().bytes.as_ref().unwrap())
                .unwrap(),
            8
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

#[test]
fn paused_plain_initial_snapshot_cannot_rollback_acknowledged_save() {
    captured_registration_cannot_undo_save(
        |backend| SharedDocument::new(0, backend, Binary),
        None,
        false,
        false,
    );
}

// Catches save-epoch revalidation bypassing the typed malformed-snapshot failure.
fn malformed_revisioned_snapshot_after_save(initial: SharedUpdate<BackendSnapshot<Option<u64>>>) {
    use std::time::Duration;

    // Only a deadlock guard: channel acknowledgements determine the schedule.
    const DEADLOCK_GUARD: Duration = Duration::from_secs(10);
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = SharedDocument::revisioned(0, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session.clone());
    let cancelled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancelled);
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        let (captured, captured_rx) = std::sync::mpsc::channel();
        let (resume, resume_rx) = std::sync::mpsc::channel();
        let (registered, registered_rx) = std::sync::mpsc::channel();
        let registration = std::thread::spawn(move || {
            let result = owner.observe_snapshots::<StorageError, _, _, _>(|producer| {
                captured.send(producer).unwrap();
                resume_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
                (
                    initial,
                    move || {
                        cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    },
                    std::future::ready(Ok(())),
                )
            });
            drop(owner);
            registered.send(()).unwrap();
            result
        });
        let producer = captured_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.memory.complete_save();
        assert_eq!(receipt.await.unwrap().revision, 1);
        resume.send(()).unwrap();
        registered_rx.recv_timeout(DEADLOCK_GUARD).unwrap();
        let guard = registration.join().unwrap().unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(
            backend.reads.lock().unwrap().is_empty(),
            "malformed input must not start revalidation"
        );
        let status = guard.status();
        assert_eq!(
            status.error().unwrap().to_string().lines().next(),
            Some("document key Load failed")
        );
        assert!(!status.is_active());
        assert!(!status.is_finished());
        assert_eq!(cancelled.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            producer
                .publish(SharedUpdate::Present(BackendSnapshot {
                    revision: Some(99),
                    bytes: Some(99_u32.to_le_bytes().to_vec()),
                }))
                .is_err()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.acknowledged_revision()))
                .await
                .unwrap(),
            (8, Some(1))
        );
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    block_on(session.close()).unwrap();
}

#[test]
fn post_save_revisioned_none_snapshot_terminates_without_revalidation() {
    malformed_revisioned_snapshot_after_save(SharedUpdate::Present(BackendSnapshot {
        revision: None,
        bytes: Some(7_u32.to_le_bytes().to_vec()),
    }));
}

#[test]
fn post_save_revisioned_absent_snapshot_terminates_without_revalidation() {
    malformed_revisioned_snapshot_after_save(SharedUpdate::Absent);
}

#[test]
fn post_save_valid_revisioned_absence_revalidates_and_keeps_producer_active() {
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = SharedDocument::revisioned(0, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let cancelled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancelled);
    block_on(runtime.run(async {
        let mut producer = None;
        let guard = owner
            .observe_snapshots::<StorageError, _, _, _>(|updates| {
                producer = Some(updates);
                (
                    SharedUpdate::Present(BackendSnapshot {
                        revision: Some(1),
                        bytes: Some(7_u32.to_le_bytes().to_vec()),
                    }),
                    move || {
                        cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    },
                    std::future::ready(Ok(())),
                )
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.memory.complete_save();
        assert_eq!(receipt.await.unwrap().revision, 1);
        {
            let mut storage = backend.memory.state.lock().unwrap();
            storage.revision = 3;
            storage.bytes = None;
        };
        let producer = producer.unwrap();
        producer
            .publish(SharedUpdate::Present(BackendSnapshot {
                revision: Some(3),
                bytes: None,
            }))
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.reads.lock().unwrap().len(), 1);
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert!(guard.status().is_absent());
        assert!(guard.status().error().is_none());
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.backend_revision().copied(),
                    state.acknowledged_revision()
                ))
                .await
                .unwrap(),
            (8, Some(3), None)
        );
        backend.memory.external_write(9);
        producer
            .publish(SharedUpdate::Present(BackendSnapshot {
                revision: Some(4),
                bytes: Some(9_u32.to_le_bytes().to_vec()),
            }))
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.reads.lock().unwrap().len(), 1);
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 9);
        assert!(guard.status().is_active());
        assert_eq!(cancelled.load(std::sync::atomic::Ordering::SeqCst), 0);
        owner.close().await.unwrap();
        assert!(guard.status().is_cancelled());
        assert_eq!(cancelled.load(std::sync::atomic::Ordering::SeqCst), 1);
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn paused_revisioned_initial_snapshot_cannot_rollback_acknowledged_save() {
    captured_registration_cannot_undo_save(
        |backend| SharedDocument::revisioned(0, backend, Binary),
        Some(1),
        true,
        false,
    );
}

#[test]
fn buffered_latest_snapshot_cannot_rollback_acknowledged_save() {
    captured_registration_cannot_undo_save(
        |backend| SharedDocument::revisioned(0, backend, Binary),
        Some(1),
        true,
        true,
    );
}

// Catches replying with captured pre-save bytes even when the actor correctly
// keeps the newly acknowledged value. This is not a latest-started-load error.
#[test]
fn keyed_pre_save_load_receipt_returns_the_acknowledged_current_value() {
    let runtime = DeterministicRuntime::new();
    let backend = CapturedRead::new();
    let (state, reducer) = SharedDocument::revisioned(0, backend.clone(), Binary);
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "pre-save-receipt",
        "binary",
    ));
    block_on(runtime.run(async {
        let _ = store.send(SharedDocumentAction::reload()).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        let (edit, receipt) = SharedDocumentAction::set_and_flush(8);
        let _ = store.send(edit).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.memory.complete_save();
        receipt.await.unwrap();
        backend.release();
        runtime.run_until_stalled().unwrap();
        assert_eq!(load.await.unwrap(), Some(8));
        assert_eq!(
            store
                .read(|state| (
                    *state.value(),
                    state.acknowledged_revision(),
                    state.backend_revision().copied(),
                    state.conflict().is_none()
                ))
                .await
                .unwrap(),
            (8, Some(1), Some(2), true)
        );
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}
