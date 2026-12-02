//! Shared-document contracts tested through stores, typed keys and owned sessions.
//!
//! Controlled completions separate permission to publish from physical I/O completion.
//! Literal values, revisions and recorded bytes provide independent test results.

#[path = "shared_document/backend_io.rs"]
mod backend_io;
#[path = "shared_document/child_lifetimes.rs"]
mod child_lifetimes;
#[path = "shared_document/keys.rs"]
mod keys;
#[path = "shared_document/loads.rs"]
mod loads;
#[path = "shared_document/producers.rs"]
mod producers;
#[path = "shared_document/session_close.rs"]
mod session_close;
#[path = "shared_document/snapshots.rs"]
mod snapshots;
#[path = "shared_document/subscribers.rs"]
mod subscribers;

use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use futures_executor::block_on;
use rca_core::{
    ActionPath, CaseStatePath, Effect, KeyedAction, KeyedActionPath, KeyedState, KeyedStatePath,
    OptionalStatePath, ReduceContext, Reducer, ReducerExt, SharedKeyCache, SharedKeyIdentity,
    SharedLoadContext, SharedReaderKey, StackAction, StackId, StackState, StatePath, Store, stack,
};
use rca_persistence::{
    Backend, BackendSession, BackendSnapshot, Codec, CompareSave, ConflictDetected, Failure,
    Operation, ReceiptError, RevisionBackend, SharedDocument, SharedDocumentAction,
    SharedDocumentOwner, SharedDocumentState, SharedUpdate,
};
use rca_test::{Completion, DeterministicRuntime, controlled_future};

/// Identifies an injected storage or codec failure without matching display text.
#[derive(Debug)]
struct StorageError(u32);

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "storage failure {}", self.0)
    }
}

impl Error for StorageError {}

/// Encodes one little-endian integer and rejects every input length except four.
struct Binary;

impl Codec<u32> for Binary {
    type Error = StorageError;

    fn encode(&self, value: &u32) -> Result<Vec<u8>, StorageError> {
        Ok(value.to_le_bytes().to_vec())
    }

    fn decode(&self, bytes: &[u8]) -> Result<u32, StorageError> {
        bytes
            .try_into()
            .map(u32::from_le_bytes)
            .map_err(|_cause| StorageError(2))
    }
}

/// Stored bytes and independent records of admitted, unfinished I/O.
struct MemoryState {
    /// Backend identity, advanced by writes rather than document edits.
    revision: u64,
    /// Persisted bytes, separate from snapshots supplied to load completions.
    bytes: Option<Vec<u8>>,
    /// Prevents new I/O once close starts; existing queues must still drain.
    closed: bool,
    /// Counts revisioned load attempts, including attempts rejected after close.
    revisioned_load_calls: usize,
    /// Counts comparison-save attempts, including attempts rejected after close.
    revisioned_save_calls: usize,
    /// Reads awaiting a test-supplied snapshot or failure.
    loads: VecDeque<Completion<Result<BackendSnapshot<u64>, StorageError>>>,
    /// Writes awaiting an explicit comparison against the current backend revision.
    saves: VecDeque<Save>,
}

/// A pending comparison-save whose input is owned independently of document state.
struct Save {
    /// Revision that must still match when the test commits this write.
    expected: u64,
    /// Captured write bytes, unaffected by later edits.
    bytes: Vec<u8>,
    /// Delivers the result after the storage lock has been released.
    completion: Completion<Result<CompareSave<u64>, StorageError>>,
}

/// In-memory backend with immediate plain I/O and controlled revisioned I/O.
///
/// Close rejects new work and waits for both recorded queues to empty. Producer
/// joins are separate controls owned by each scenario, not by this backend.
#[derive(Clone)]
struct Memory {
    /// Shared storage and pending I/O, with no lock held across an await.
    state: Arc<Mutex<MemoryState>>,
    /// Coalesces notifications when a recorded read or write finishes.
    changed: async_channel::Sender<()>,
    /// Wakes close so it can inspect both queues again.
    notifications: async_channel::Receiver<()>,
}

impl Memory {
    /// Starts with absent bytes at revision one and no admitted work.
    fn new() -> Self {
        let (changed, notifications) = async_channel::bounded(1);
        Self {
            state: Arc::new(Mutex::new(MemoryState {
                revision: 1,
                bytes: None,
                closed: false,
                revisioned_load_calls: 0,
                revisioned_save_calls: 0,
                loads: VecDeque::new(),
                saves: VecDeque::new(),
            })),
            changed,
            notifications,
        }
    }

    /// Finishes a chosen read without changing persisted bytes or its revision.
    fn complete(&self, index: usize, result: Result<BackendSnapshot<u64>, StorageError>) {
        let completion = self.state.lock().unwrap().loads.remove(index).unwrap();
        // Superseded delivery can be dropped, but actual I/O completion remains explicit.
        let _ = completion.complete(result);
        let _ = self.changed.try_send(());
    }

    /// Records an external write without completing or notifying a document read.
    fn external_write(&self, value: u32) {
        let mut state = self.state.lock().unwrap();
        state.revision += 1;
        state.bytes = Some(value.to_le_bytes().to_vec());
    }

    /// Commits the oldest queued write and then delivers its comparison result.
    fn complete_save(&self) {
        let (completion, result) = self.commit_save();
        let _ = completion.complete(Ok(result));
        let _ = self.changed.try_send(());
    }

    /// Separates the persisted comparison result from delivery to the document.
    fn commit_save(
        &self,
    ) -> (
        Completion<Result<CompareSave<u64>, StorageError>>,
        CompareSave<u64>,
    ) {
        {
            let mut state = self.state.lock().unwrap();
            let save = state.saves.pop_front().unwrap();
            let result = if state.revision == save.expected {
                state.revision += 1;
                state.bytes = Some(save.bytes);
                CompareSave::Saved(state.revision)
            } else {
                CompareSave::Conflict(BackendSnapshot {
                    revision: state.revision,
                    bytes: state.bytes.clone(),
                })
            };
            (save.completion, result)
        }
    }
}

impl Backend for Memory {
    type Error = StorageError;

    fn load(&self) -> impl Future<Output = Result<Option<Vec<u8>>, StorageError>> + Send {
        std::future::poll_fn(move |_| {
            let state = self.state.lock().unwrap();
            if state.closed {
                return std::task::Poll::Ready(Err(StorageError(4)));
            }
            std::task::Poll::Ready(Ok(state.bytes.clone()))
        })
    }

    fn save(&self, bytes: Vec<u8>) -> impl Future<Output = Result<(), StorageError>> + Send {
        let mut bytes = Some(bytes);
        std::future::poll_fn(move |_| {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                return std::task::Poll::Ready(Err(StorageError(4)));
            }
            state.revision += 1;
            state.bytes = Some(bytes.take().expect("save future polled after completion"));
            std::task::Poll::Ready(Ok(()))
        })
    }
}

impl BackendSession for Memory {
    async fn close(&self) -> Result<(), StorageError> {
        loop {
            {
                let mut state = self.state.lock().unwrap();
                state.closed = true;
                if state.loads.is_empty() && state.saves.is_empty() {
                    return Ok(());
                }
            }
            self.notifications.recv().await.unwrap();
        }
    }
}

impl RevisionBackend for Memory {
    type Revision = u64;

    async fn load_revisioned(&self) -> Result<BackendSnapshot<u64>, StorageError> {
        let (completion, future) = controlled_future();
        {
            let mut state = self.state.lock().unwrap();
            state.revisioned_load_calls += 1;
            if state.closed {
                return Err(StorageError(4));
            }
            state.loads.push_back(completion);
        };
        future.await.map_err(|_cause| StorageError(5))?
    }

    async fn compare_and_save(
        &self,
        expected: u64,
        bytes: Vec<u8>,
    ) -> Result<CompareSave<u64>, StorageError> {
        let (completion, future) = controlled_future();
        {
            let mut state = self.state.lock().unwrap();
            state.revisioned_save_calls += 1;
            if state.closed {
                return Err(StorageError(4));
            }
            state.saves.push_back(Save {
                expected,
                bytes,
                completion,
            });
        };
        future.await.map_err(|_cause| StorageError(5))?
    }
}

/// Builds literal backend evidence without reading document state.
fn present(revision: u64, value: u32) -> BackendSnapshot<u64> {
    BackendSnapshot {
        revision,
        bytes: Some(value.to_le_bytes().to_vec()),
    }
}

/// Drives a wholly in-memory schedule with a finite stall guard, not a time limit.
///
/// Do not use this helper for scenarios that require an external thread or I/O wake.
fn run_document_session_contract(
    runtime: &DeterministicRuntime,
    scenario: impl Future<Output = ()> + Send,
) {
    let mut driving = Box::pin(runtime.run(scenario));
    let mut context = Context::from_waker(Waker::noop());
    // These in-memory scenarios need no external wake; stalled replies must fail.
    for _ in 0..64 {
        if let Poll::Ready(result) = driving.as_mut().poll(&mut context) {
            result.unwrap();
            return;
        }
    }
    panic!("document session contract exceeded 64 client polls");
}

/// Pairs an identity route with the supplied session, including intentional mismatches.
fn document_owner<R: Clone + Eq + Send + 'static>(
    store: &Store<SharedDocumentState<u32, R>, SharedDocumentAction<u32, R>>,
    session: rca_persistence::SharedDocumentSession,
) -> SharedDocumentOwner<u32, R> {
    SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<u32, R>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<u32, R>| Some(action),
                |action| action,
            ),
        ),
        |value: &u32| *value,
        session,
    )
}
