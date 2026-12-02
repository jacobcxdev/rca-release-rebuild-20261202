//! Bridges document persistence, reload authority and explicitly owned producer sessions.
//!
//! Plain and revisioned constructors share the ordinary Document's private
//! revision/barrier transitions. Backend revisions, local edit revisions, load
//! attempts and subscription lifetimes remain different identities. Retain the
//! external session before moving the reducer into a Store, and close it after
//! stopping its owner; delivery cancellation alone never proves physical join.

mod attachment;
mod reducer;
mod session;
#[cfg(test)]
pub(crate) mod tests;

use std::any::Any;
use std::error::Error;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use rca_core::{Effect, SharedAccessError, SharedSubscriber};

use crate::document_transitions::Transitions;
use crate::receipt::{Reply, channel};
use crate::revision::{
    BackendSession, BackendSnapshot, CompareSave, NoBackendRevision, RevisionBackend,
};
use crate::{Attempt, Codec, Failure, Operation, Receipt, SharedSubscription, State};

use attachment::KeyErrorKind;
pub use attachment::{DocumentKey, DocumentKeyError, SharedDocumentOwner};
use session::SessionInner;
pub use session::{SessionCloseError, SessionFailure, SharedDocumentSession};

/// Owns backend or producer work independently of the reducer and its state.
type OwnedFuture<Output> = Pin<Box<dyn Future<Output = Output> + Send + 'static>>;
/// Copies a value according to the owner's snapshot policy.
type Capture<Value> = dyn Fn(&Value) -> Value + Send + Sync;
/// Delivers one load result after the actor commits the corresponding state.
type LoadReply<Value> = async_channel::Sender<Result<Option<Value>, DocumentKeyError>>;
/// Transfers one producer effect from a borrowed action into the actor.
type PendingEffect<Value, Revision> =
    Mutex<Option<Box<Effect<SharedDocumentAction<Value, Revision>>>>>;
/// Starts a read using the backend and codec retained by the state's binding.
type Load<Value, Revision> =
    dyn Fn() -> OwnedFuture<Result<Loaded<Value, Revision>, Failure>> + Send + Sync;
/// Saves an owned value using its backend comparison and local acknowledgement revisions.
type Save<Value, Revision> = dyn Fn(Value, Revision, u64) -> OwnedFuture<Result<Saved<Value, Revision>, Failure>>
    + Send
    + Sync;
/// Decodes plain bytes and pairs them with the unversioned marker.
type PlainDecode<Value, Revision> =
    dyn Fn(Option<Vec<u8>>) -> Loaded<Value, Revision> + Send + Sync;
/// Decodes only snapshots with the backend's actual comparison capability.
enum Decode<Value, Revision> {
    /// Plain snapshots carry bytes but no external comparison identity.
    Plain(
        /// Produces the unversioned marker with the decoded bytes.
        Box<PlainDecode<Value, Revision>>,
    ),
    /// Revisioned snapshots must supply their concrete comparison identity.
    Revisioned(
        /// Preserves that identity beside raw and decoded evidence.
        Box<dyn Fn(BackendSnapshot<Revision>) -> Loaded<Value, Revision> + Send + Sync>,
    ),
}

/// Retains raw and decoded load evidence until the actor accepts or rejects it.
#[derive(Clone)]
struct Loaded<Value, Revision> {
    /// Backend comparison identity, or the zero-sized marker for plain storage.
    revision: Revision,
    /// Exact loaded bytes, absent when storage has no value.
    bytes: Option<Vec<u8>>,
    /// Decoded value or original codec failure, independent of storage presence.
    decoded: Result<Option<Value>, Failure>,
}

/// Distinguishes a successful write from an atomic comparison failure.
enum Saved<Value, Revision> {
    /// Carries the new backend identity, or the plain storage marker.
    Committed(
        /// Identity returned by the successful write.
        Revision,
    ),
    /// Retains the external value that prevented the write.
    Conflict(
        /// Original conflicting backend evidence.
        SharedConflict<Value, Revision>,
    ),
}

/// Retains actual conflicting backend revision, raw bytes and decoded evidence.
pub struct SharedConflict<Value, Revision> {
    /// Backend identity observed by the failed comparison or conflicting reload.
    revision: Revision,
    /// Original external bytes, including bytes that the codec cannot decode.
    bytes: Option<Vec<u8>>,
    /// Decoded external value or its original codec failure.
    decoded: Result<Option<Value>, Failure>,
}

impl<Value, Revision> SharedConflict<Value, Revision> {
    /// Returns the conflicting backend identity, not the local edit revision.
    #[must_use]
    pub const fn revision(&self) -> &Revision {
        &self.revision
    }

    /// Returns exact external bytes, or absence.
    #[must_use]
    pub fn bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }

    /// Returns decoded external value when storage was present and decoding succeeded.
    #[must_use]
    pub fn value(&self) -> Option<&Value> {
        self.decoded.as_ref().ok().and_then(Option::as_ref)
    }

    /// Returns an original decode failure without discarding the raw evidence.
    #[must_use]
    pub fn decode_error(&self) -> Option<&Failure> {
        self.decoded.as_ref().err()
    }
}

impl<Value: Clone, Revision: Clone> Clone for SharedConflict<Value, Revision> {
    fn clone(&self) -> Self {
        Self {
            revision: self.revision.clone(),
            bytes: self.bytes.clone(),
            decoded: self.decoded.clone(),
        }
    }
}

impl<Value, Revision> fmt::Debug for SharedConflict<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedConflict").finish_non_exhaustive()
    }
}

/// Identifies a failed atomic comparison; inspect the document's retained conflict evidence.
#[derive(Clone, Copy, Debug)]
pub struct ConflictDetected;

impl fmt::Display for ConflictDetected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("backend revision changed before save")
    }
}
impl Error for ConflictDetected {}

/// Holds independently fenced reload state alongside the authoritative local document state.
pub struct SharedDocumentState<Value, Revision = NoBackendRevision> {
    /// Resolves this state's backend and codec, never an interpreter's logical ID.
    binding: Weak<Binding<Value, Revision>>,
    /// Identifies the external owner responsible for admission and physical joins.
    session: Weak<SessionInner>,
    /// Owns the value, edit revisions and persistence barriers.
    document: State<Value>,
    /// Latest reload attempt whose completion can still change this state.
    loading: Option<Attempt>,
    /// Latest successfully committed save attempt.
    last_save: Option<Attempt>,
    /// Save identity captured when the current reload began.
    load_started_after: Option<Attempt>,
    /// External snapshot held until an overlapping save resolves its comparison.
    deferred: Option<(Attempt, Loaded<Value, Revision>)>,
    /// Failure from the latest accepted load or decode.
    load_error: Option<Failure>,
    /// Loaded or saved comparison identity, or the unversioned marker for plain storage.
    backend_revision: Option<Revision>,
    /// Hides the plain storage marker from the public comparison-identity accessor.
    revisioned: bool,
    /// External evidence preserved while local edits remain unacknowledged.
    conflict: Option<SharedConflict<Value, Revision>>,
    /// Distinguishes an accepted value from an unmaterialised seed.
    present: bool,
    /// One caller awaiting the current reload, with its cancellation authority.
    reply: Option<PendingLoad<Value>>,
    /// Weak cache subscribers updated after the actor accepts a value.
    subscribers: Vec<ReferenceSubscription<Value>>,
    /// Weak producer registrations cancelled when this state is aborted.
    producers: Vec<Weak<Registration>>,
}

/// Prepares user-defined clones and comparisons before the final cancellation locks.
struct PreparedLoad<Value, Revision> {
    /// A newer successful save makes this independent reload obsolete.
    superseded: bool,
    /// Local edits or a correlated save prevent replacement of the local value.
    has_pending: bool,
    /// A different backend revision conflicts with pending local edits.
    conflicted: bool,
    /// Snapshot retained until the overlapping save reports its result.
    deferred: Option<(Attempt, Loaded<Value, Revision>)>,
    /// Prepared conflict replacement, leaving old evidence owned by the caller.
    conflict: Replacement<Option<SharedConflict<Value, Revision>>>,
    /// Prepared failure replacement, dropped outside the cancellation locks.
    error: Option<Failure>,
    /// Prepared external value or absence, distinct from retaining the old value.
    accepted: Replacement<Option<Value>>,
    /// Comparison identity paired with the prepared external value.
    backend_revision: Option<Revision>,
}

/// Distinguishes no update from replacing a field with an optional empty value.
enum Replacement<Value> {
    /// Leaves the current field unchanged.
    Keep,
    /// Exchanges the prepared value with the old field under a commit lock.
    Replace(
        /// New field value, then the displaced value after the exchange.
        Value,
    ),
}

impl<Value, Revision> SharedDocumentState<Value, Revision> {
    /// Returns the current retained value, including while reloads are pending.
    #[must_use]
    pub fn value(&self) -> &Value {
        self.document.value()
    }

    /// Returns the current local edit revision.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.document.revision()
    }

    /// Returns only a genuinely acknowledged local revision.
    #[must_use]
    pub fn acknowledged_revision(&self) -> Option<u64> {
        self.document.acknowledged_revision()
    }

    /// Reports whether the latest started reload still owns completion authority.
    #[must_use]
    pub fn is_loading(&self) -> bool {
        self.loading.is_some()
            && self.reply.as_ref().is_none_or(|pending| {
                pending.token.is_active()
                    && pending.authority.as_ref().is_none_or(|authority| {
                        authority
                            .upgrade()
                            .is_some_and(|registration| registration.active.load(Ordering::Acquire))
                    })
            })
    }

    /// Returns the latest authoritative load's original typed failure.
    #[must_use]
    pub const fn load_error(&self) -> Option<&Failure> {
        self.load_error.as_ref()
    }

    /// Returns the latest acknowledged or loaded backend identity when supported.
    #[must_use]
    pub const fn backend_revision(&self) -> Option<&Revision> {
        if self.revisioned {
            self.backend_revision.as_ref()
        } else {
            None
        }
    }

    /// Returns external evidence retained without overwriting pending local edits.
    #[must_use]
    pub const fn conflict(&self) -> Option<&SharedConflict<Value, Revision>> {
        self.conflict.as_ref()
    }

    /// Returns the existing persistence state and barrier diagnostics.
    #[must_use]
    pub const fn document(&self) -> &State<Value> {
        &self.document
    }
}

impl<Value, Revision> fmt::Debug for SharedDocumentState<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDocumentState")
            .field("loading", &self.is_loading())
            .finish_non_exhaustive()
    }
}

/// Requests shared document operations without exposing completion constructors.
///
/// [`Self::set_and_flush`], [`Self::flush`], and [`Self::close`] each return an action and a [`Receipt`].
/// A Store commit means the reducer processed the action. The receipt reports the persistence outcome.
/// Before the first successful load, an open document rejects all three requests with [`NotLoaded`](crate::ReceiptError::NotLoaded).
/// It keeps its value, writes nothing, and still accepts later edits after loading.
/// An aborted document or a closed document session rejects these requests with [`Aborted`](crate::ReceiptError::Aborted).
pub struct SharedDocumentAction<Value, Revision = NoBackendRevision>(
    /// Separates public commands from completions that only this module constructs.
    SharedKind<Value, Revision>,
);

/// Routes user commands, key requests and private I/O completions through one actor.
enum SharedKind<Value, Revision> {
    /// Reads storage and replaces any older reload attempt.
    Reload,
    /// Retires the latest reload without claiming physical I/O completion.
    CancelLoad,
    /// Commits an edit and captures its persistence barrier together.
    SetAndFlush {
        /// Value copied into state and subsequently into a save snapshot.
        value: Value,
        /// Acknowledges the captured edit revision after a successful save.
        reply: Reply,
    },
    /// Captures a barrier, optionally preventing further edits.
    Flush {
        /// Permanently closes logical editing when true.
        closing: bool,
        /// Acknowledges the revision present when this action is reduced.
        reply: Reply,
    },
    /// Aborts whichever document currently occupies this route.
    Abort,
    /// Stops only the document owned by an external owner's original session.
    OwnerClose {
        /// Remains distinct if a live required route now contains replacement state.
        session: Weak<SessionInner>,
    },
    /// Starts a key load only for its original session and live caller.
    KeyLoad {
        /// Exact session that issued the key.
        session: Weak<SessionInner>,
        /// Cancellation authority shared with the caller's load future.
        token: Arc<LoadToken>,
        /// Receives the accepted value, absence or load failure.
        reply: LoadReply<Value>,
        /// Copies the actor-owned value for this key's consumer.
        capture: Arc<Capture<Value>>,
    },
    /// Retires a dropped key load without affecting a newer load.
    KeyCancel {
        /// Exact session that issued the cancelled load.
        session: Weak<SessionInner>,
        /// Identifies the load to cancel, even if the route remains live.
        token: Arc<LoadToken>,
    },
    /// Saves a value captured by a key before its future is first polled.
    KeySave {
        /// Exact session that issued the key.
        session: Weak<SessionInner>,
        /// Owned snapshot captured at the public save call.
        value: Value,
        /// Reports persistence of the committed local revision.
        reply: Reply,
    },
    /// Registers a weak shared-cache subscriber at an actor commit boundary.
    Subscribe {
        /// Exact session that owns the requested subscription.
        session: Weak<SessionInner>,
        /// Registration that fails if the action is discarded before admission.
        pending: PendingRegistration<Value>,
    },
    /// Transfers one external producer's delivery effect into the actor.
    Observe {
        /// Exact session that owns the producer and its physical join.
        session: Weak<SessionInner>,
        /// One-use handoff that fails if the action is discarded.
        pending: PendingProducer<Value, Revision>,
    },
    /// Applies a producer snapshot or requests a new read when its snapshot is stale.
    ExternalLoad {
        /// Exact session under which the producer was admitted.
        session: Weak<SessionInner>,
        /// Registration that can revoke this delivery before the final commit.
        registration: Weak<Registration>,
        /// Acknowledges this update before the producer delivers its next update.
        reply: LoadReply<Value>,
        /// Copies values for the producer's acknowledgement.
        capture: Arc<Capture<Value>>,
        /// Observed snapshot and registration-time save epoch, or a reload hint.
        snapshot: Option<(u64, BackendSnapshot<Option<Revision>>)>,
    },
    /// Publishes the producer's final status after all delivered updates.
    ProducerTerminal {
        /// Exact session under which the producer was admitted.
        session: Weak<SessionInner>,
        /// Result whose destructor closes a discarded terminal delivery.
        terminal: ProducerTerminal,
    },
    /// Completes one reload while retaining its actual resource owner.
    Loaded {
        /// Keeps the backend binding alive until the action is reduced or discarded.
        _session: Arc<SessionInner>,
        /// Excludes older or cancelled reload completions.
        attempt: Attempt,
        /// Raw and decoded backend evidence, or the original load failure.
        result: Result<Loaded<Value, Revision>, Failure>,
    },
    /// Completes one save while retaining its actual resource owner.
    Saved {
        /// Keeps the backend binding alive until the action is reduced or discarded.
        _session: Arc<SessionInner>,
        /// Identifies the save independently of its local edit revision.
        attempt: Attempt,
        /// Local revision represented by the saved snapshot.
        revision: u64,
        /// Successful backend identity, comparison conflict or original failure.
        result: Result<Saved<Value, Revision>, Failure>,
    },
}

/// Owns the acknowledgement and authority for one key or producer reload.
struct PendingLoad<Value> {
    /// Lets a caller that drops its unfinished load revoke permission to publish.
    token: Arc<LoadToken>,
    /// Receives one result after the final actor commit check.
    reply: LoadReply<Value>,
    /// Copies the accepted value without borrowing actor state across an await.
    capture: Arc<Capture<Value>>,
    /// Additional producer authority, absent for an ordinary key load.
    authority: Option<Weak<Registration>>,
}

/// Serialises caller cancellation with the last load-commit check.
struct LoadToken {
    /// Fast cancellation check before work and under the commit lock.
    active: AtomicBool,
    /// Prevents cancellation from racing the accepted-value exchange.
    commit: Mutex<()>,
}

impl LoadToken {
    /// Creates authority for a single new load.
    fn new() -> Self {
        Self {
            active: AtomicBool::new(true),
            commit: Mutex::new(()),
        }
    }

    /// Observes cancellation before work and under the final commit lock.
    fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Changes authority only while no load can commit through this token.
    fn cancel(&self) {
        let _commit = self.commit.lock().expect("document load token poisoned");
        self.active.store(false, Ordering::Release);
    }
}

/// Transfers one producer effect without requiring its stream to implement Clone.
struct PendingProducer<Value, Revision> {
    /// Fails admission if this handoff is discarded before actor validation.
    registration: Arc<Registration>,
    /// Effect taken once from the borrowed private action.
    effect: PendingEffect<Value, Revision>,
}

impl<Value, Revision> Drop for PendingProducer<Value, Revision> {
    fn drop(&mut self) {
        if self.registration.status().is_pending() {
            self.registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended));
        }
    }
}

/// Retains the final producer result until actor validation or delivery teardown.
struct ProducerTerminal {
    /// Receives the terminal status or an Ended failure if delivery is lost.
    registration: Arc<Registration>,
    /// Original producer result, not a physical-join acknowledgement.
    outcome: Result<(), DocumentKeyError>,
}

impl Drop for ProducerTerminal {
    fn drop(&mut self) {
        if self.registration.active.load(Ordering::Acquire) {
            self.registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended));
        }
    }
}

/// Ends the registration when a delivery task stops before its terminal handoff.
struct ProducerDelivery {
    /// Registration whose status survives task cancellation.
    registration: Arc<Registration>,
    /// True only after the actor accepts the terminal action into its queue.
    completed: bool,
}

impl Drop for ProducerDelivery {
    fn drop(&mut self) {
        if !self.completed {
            self.registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended));
        }
    }
}

/// Records one registration's progress, preserving the first terminal result.
#[derive(Clone, Debug)]
enum SubscriptionPhase {
    /// The actor has not yet validated the queued registration.
    Pending,
    /// The actor accepted the registration and can deliver further values.
    Active {
        /// Distinguishes observed storage absence from a stored optional value.
        present: bool,
    },
    /// All producer updates and the normal terminal result reached the actor.
    Finished,
    /// Delivery was explicitly cancelled.
    Cancelled,
    /// Retains the first registration, access or producer failure.
    Failed(
        /// Original terminal failure shared across status snapshots.
        DocumentKeyError,
    ),
}

/// Exposes asynchronous registration and delivery results through the document owner.
#[derive(Clone, Debug)]
pub struct DocumentSubscriptionStatus(
    /// Snapshot of the registration phase, independent of subsequent changes.
    SubscriptionPhase,
);

impl DocumentSubscriptionStatus {
    /// Reports a registration admitted but not yet validated at actor commit.
    #[must_use]
    pub const fn is_pending(&self) -> bool {
        matches!(self.0, SubscriptionPhase::Pending)
    }

    /// Reports accepted registration with no terminal outcome.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.0, SubscriptionPhase::Active { .. })
    }

    /// Reports explicit observed absence, distinct from stored optional None.
    #[must_use]
    pub const fn is_absent(&self) -> bool {
        matches!(self.0, SubscriptionPhase::Active { present: false })
    }

    /// Reports explicit cancellation rather than normal producer drainage.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self.0, SubscriptionPhase::Cancelled)
    }

    /// Reports normal terminal drainage rather than failure or cancellation.
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        matches!(self.0, SubscriptionPhase::Finished)
    }

    /// Returns the original registration, producer or delivery failure.
    #[must_use]
    pub const fn error(&self) -> Option<&DocumentKeyError> {
        if let SubscriptionPhase::Failed(error) = &self.0 {
            Some(error)
        } else {
            None
        }
    }
}

/// Couples publication authority, inspectable status and once-only provider cancellation.
struct Registration {
    /// Fast rejection flag, changed with the terminal status under the commit lock.
    active: AtomicBool,
    /// Serialises terminal transitions with shared-value publication and load acceptance.
    commit: Mutex<()>,
    /// First terminal result is permanent, including during reentrant teardown.
    phase: Mutex<SubscriptionPhase>,
    /// Cancellation handle taken before any user callback runs.
    provider: Mutex<Option<SharedSubscription>>,
}

impl Registration {
    /// Creates a pending registration that owns publication authority until revoked.
    fn new() -> Arc<Self> {
        Arc::new(Self {
            active: AtomicBool::new(true),
            commit: Mutex::new(()),
            phase: Mutex::new(SubscriptionPhase::Pending),
            provider: Mutex::new(None),
        })
    }

    /// Copies status without cloning an original user error or invoking its methods.
    fn status(&self) -> DocumentSubscriptionStatus {
        DocumentSubscriptionStatus(
            self.phase
                .lock()
                .expect("document subscription poisoned")
                .clone(),
        )
    }

    /// Updates a nonterminal phase and drops displaced data outside the status lock.
    fn update(&self, phase: SubscriptionPhase) {
        let previous = {
            let mut current = self.phase.lock().expect("document subscription poisoned");
            if matches!(
                *current,
                SubscriptionPhase::Finished
                    | SubscriptionPhase::Cancelled
                    | SubscriptionPhase::Failed(_)
            ) {
                return;
            }
            std::mem::replace(&mut *current, phase)
        };
        drop(previous);
    }

    /// Commits a failure before cancelling the external provider.
    fn fail(&self, failure: DocumentKeyError) {
        self.terminate(SubscriptionPhase::Failed(failure));
        self.cancel_provider();
    }

    /// Revokes publication before cancelling the external provider.
    fn cancel(&self) {
        self.terminate(SubscriptionPhase::Cancelled);
        self.cancel_provider();
    }

    /// Records normal delivery completion before releasing the external provider.
    fn finish(&self) {
        self.terminate(SubscriptionPhase::Finished);
        self.cancel_provider();
    }

    /// Claims provider cancellation once and invokes it outside every registration lock.
    fn cancel_provider(&self) {
        let provider = self
            .provider
            .lock()
            .expect("document provider poisoned")
            .take();
        if let Some(provider) = provider {
            provider.cancel();
        }
    }

    /// Revokes authority and preserves the first terminal cause before user destructors run.
    fn terminate(&self, phase: SubscriptionPhase) {
        let discarded = {
            let _commit = self.commit.lock().expect("document commit poisoned");
            let mut current = self.phase.lock().expect("document subscription poisoned");
            // Commit the cause with its delivery fence so teardown cannot replace
            // it with a synthetic Ended failure.
            self.active.store(false, Ordering::Release);
            if matches!(
                *current,
                SubscriptionPhase::Finished
                    | SubscriptionPhase::Cancelled
                    | SubscriptionPhase::Failed(_)
            ) {
                phase
            } else {
                std::mem::replace(&mut *current, phase)
            }
        };
        drop(discarded);
    }

    /// Exchanges a shared value only while both session and registration remain active.
    ///
    /// Preparation and displaced-value destruction occur outside the commit locks.
    fn publish<Value>(
        &self,
        session: &SessionInner,
        subscriber: &SharedSubscriber<Value>,
        mut value: Value,
    ) -> Result<bool, SharedAccessError> {
        let Some(publication) = subscriber.prepare_publication() else {
            return Ok(false);
        };
        let result = {
            let _session = session
                .commit
                .lock()
                .expect("document session commit poisoned");
            let _commit = self.commit.lock().expect("document commit poisoned");
            if self.active.load(Ordering::Acquire) && session.open.load(Ordering::Acquire) {
                publication.try_replace(&mut value)
            } else {
                Ok(false)
            }
        };
        drop(value);
        result
    }
}

/// Retains an unvalidated subscription and fails it if actor admission is lost.
struct PendingRegistration<Value> {
    /// Authority and status that survive the borrowed action.
    registration: Arc<Registration>,
    /// Weak shared-cache endpoint, which does not retain its value owner.
    subscriber: SharedSubscriber<Value>,
    /// Copies the value current at the registration's actor commit.
    capture: Arc<Capture<Value>>,
}

impl<Value> Drop for PendingRegistration<Value> {
    fn drop(&mut self) {
        if self.registration.status().is_pending() {
            self.registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended));
        }
    }
}

/// Links an accepted document subscription to its weak shared-cache endpoint.
struct ReferenceSubscription<Value> {
    /// Registration owner can disappear independently of the document state.
    registration: Weak<Registration>,
    /// Endpoint that can reject publication after its cache reference ends.
    subscriber: SharedSubscriber<Value>,
    /// Copies each accepted document value for this subscriber.
    capture: Arc<Capture<Value>>,
}

/// Owns cancellation and inspectable asynchronous outcomes for one document subscription.
#[derive(Clone)]
pub struct DocumentSubscription {
    /// Shared once-only cancellation, including final-handle destruction.
    cancellation: SharedSubscription,
    /// Inspectable status retained independently of provider lifetime.
    registration: Arc<Registration>,
}

impl DocumentSubscription {
    /// Requests cancellation once across all copies of this handle.
    ///
    /// This does not wait for the producer to stop.
    ///
    /// # Panics
    /// A panic from the cancellation callback or a poisoned control lock propagates to the caller.
    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    /// Returns the current registration status without waiting for another update.
    ///
    /// # Panics
    /// A poisoned status lock causes a panic.
    #[must_use]
    pub fn status(&self) -> DocumentSubscriptionStatus {
        self.registration.status()
    }
}

impl fmt::Debug for DocumentSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentSubscription")
            .finish_non_exhaustive()
    }
}

impl<Value, Revision> SharedDocumentAction<Value, Revision> {
    /// Starts a reload and immediately supersedes the previous load when the actor accepts it.
    #[must_use]
    pub const fn reload() -> Self {
        Self(SharedKind::Reload)
    }

    /// Retires the latest reload without acknowledging persistence or rolling back I/O.
    #[must_use]
    pub const fn cancel_load() -> Self {
        Self(SharedKind::CancelLoad)
    }

    /// Requests an edit and a flush together for a loaded document.
    ///
    /// After the document accepts close, it rejects the edit with [`Closing`](crate::ReceiptError::Closing).
    /// Submit the action, then await its [`Receipt`] to learn whether persistence succeeded.
    #[must_use = "submit the action and await its captured-revision receipt"]
    pub fn set_and_flush(value: Value) -> (Self, Receipt) {
        let (reply, receipt) = channel();
        (Self(SharedKind::SetAndFlush { value, reply }), receipt)
    }

    /// Requests acknowledgement of the loaded document's current local revision.
    ///
    /// A later save can satisfy the receipt without writing every intermediate value.
    /// After the document accepts close, the receipt returns [`Closing`](crate::ReceiptError::Closing).
    #[must_use = "submit the action and await its persistence receipt"]
    pub fn flush() -> (Self, Receipt) {
        Self::barrier(false)
    }

    /// Requests a final save and stops later edits once the document accepts close.
    ///
    /// Before the first successful load, close does not prevent later edits.
    /// Once the document accepts close, a failed save does not reopen it for edits.
    /// To save before shutdown, submit this action and await its [`Receipt`].
    /// A successful receipt acknowledges the final local revision. It does not close the backend session.
    /// To also wait for backend work to stop, await [`SharedDocumentOwner::close`] separately.
    #[must_use = "submit the action and await its persistence receipt"]
    pub fn close() -> (Self, Receipt) {
        Self::barrier(true)
    }

    /// Permanently aborts delivery; the external session still owes physical joins.
    ///
    /// Pending/new barriers resolve with `Aborted` after publication. While the
    /// session remains open, terminal acknowledgements exclude inherited named
    /// cancellation identities, including the save being aborted. Root task
    /// cancellation, scope removal, shutdown and explicit wrappers still own
    /// their delivery.
    #[must_use]
    pub const fn abort() -> Self {
        Self(SharedKind::Abort)
    }

    /// Pairs a logical flush or close command with its captured-revision acknowledgement.
    fn barrier(closing: bool) -> (Self, Receipt) {
        let (reply, receipt) = channel();
        (Self(SharedKind::Flush { closing, reply }), receipt)
    }
}

impl<Value, Revision> fmt::Debug for SharedDocumentAction<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDocumentAction")
            .finish_non_exhaustive()
    }
}

/// Interprets one authoritative document state machine through explicit backend capabilities.
pub struct SharedDocument<Value, Revision = NoBackendRevision> {
    /// Shares the ordinary document's revision and barrier rules.
    transitions: Transitions,
    /// Resource binding used by states created from this reducer.
    binding: Arc<Binding<Value, Revision>>,
    /// External lifetime owner that must survive the reducer when joins remain pending.
    session: SharedDocumentSession,
}

/// Erases backend and codec types while preserving a state's exact resource pairing.
struct Binding<Value, Revision> {
    /// Starts a backend read and retains its raw bytes alongside the decoded result.
    load: Box<Load<Value, Revision>>,
    /// Saves an owned snapshot using the corresponding backend comparison identity.
    save: Box<Save<Value, Revision>>,
    /// Decodes an external snapshot without another backend read.
    decode: Decode<Value, Revision>,
}

impl<Value: Clone + Send + 'static> SharedDocument<Value> {
    /// Creates a shared document that writes without comparing backend revisions.
    ///
    /// This constructor uses [`Backend::save`](crate::Backend::save), including for backends that implement [`RevisionBackend`].
    /// This mode exposes no backend revision and cannot identify a notification as its own write.
    /// To prevent a stale write from replacing another writer's value, use [`Self::revisioned`].
    #[must_use]
    pub fn new<Storage: BackendSession, Encoding: Codec<Value>>(
        seed: Value,
        backend: Storage,
        codec: Encoding,
    ) -> (SharedDocumentState<Value>, Self) {
        let backend = Arc::new(backend);
        let codec = Arc::new(codec);
        let snapshot_codec = Arc::clone(&codec);
        let decode = Decode::Plain(Box::new(move |bytes: Option<Vec<u8>>| Loaded {
            revision: NoBackendRevision(()),
            decoded: bytes
                .as_deref()
                .map(|bytes| snapshot_codec.decode(bytes))
                .transpose()
                .map_err(|error| Failure::new(Operation::Decode, None, error)),
            bytes,
        }));
        let session_backend = Arc::clone(&backend);
        let loading = Arc::clone(&backend);
        let decoding = Arc::clone(&codec);
        let load = Box::new(move || {
            let backend = Arc::clone(&loading);
            let codec = Arc::clone(&decoding);
            Box::pin(async move {
                let bytes = backend
                    .load()
                    .await
                    .map_err(|error| Failure::new(Operation::Load, None, error))?;
                let decoded = bytes
                    .as_deref()
                    .map(|bytes| codec.decode(bytes))
                    .transpose()
                    .map_err(|error| Failure::new(Operation::Decode, None, error));
                Ok(Loaded {
                    revision: NoBackendRevision(()),
                    bytes,
                    decoded,
                })
            }) as OwnedFuture<_>
        });
        let save = Box::new(move |value, _: NoBackendRevision, revision| {
            let backend = Arc::clone(&backend);
            let codec = Arc::clone(&codec);
            Box::pin(async move {
                let bytes = codec
                    .encode_owned(value)
                    .map_err(|error| Failure::new(Operation::Encode, Some(revision), error))?;
                backend
                    .save(bytes)
                    .await
                    .map_err(|error| Failure::new(Operation::Save, Some(revision), error))?;
                Ok(Saved::Committed(NoBackendRevision(())))
            }) as OwnedFuture<_>
        });
        Self::assembled(seed, load, save, decode, session_backend)
    }

    /// Creates a shared document that compares the backend revision before each write.
    ///
    /// If another writer changes the backend revision, the comparison rejects the write.
    /// The document keeps its local value. [`SharedDocumentState::conflict`] exposes the external revision and the bytes, or their absence.
    /// The application decides how to reconcile the values.
    ///
    /// For example, a flush and a subsequent close can both wait for the same save.
    /// If that save finds a conflict, both receipts return [`ReceiptError::Persistence`](crate::ReceiptError::Persistence) with [`ConflictDetected`] as the cause.
    /// The backend keeps the other writer's data. The document still rejects edits because it accepted close.
    #[must_use]
    pub fn revisioned<Storage, Encoding>(
        seed: Value,
        backend: Storage,
        codec: Encoding,
    ) -> (
        SharedDocumentState<Value, Storage::Revision>,
        SharedDocument<Value, Storage::Revision>,
    )
    where
        Storage: RevisionBackend + BackendSession,
        Encoding: Codec<Value>,
    {
        let backend = Arc::new(backend);
        let codec = Arc::new(codec);
        let snapshot_codec = Arc::clone(&codec);
        let decode = Decode::Revisioned(Box::new(
            move |snapshot: BackendSnapshot<Storage::Revision>| Loaded {
                revision: snapshot.revision,
                decoded: snapshot
                    .bytes
                    .as_deref()
                    .map(|bytes| snapshot_codec.decode(bytes))
                    .transpose()
                    .map_err(|error| Failure::new(Operation::Decode, None, error)),
                bytes: snapshot.bytes,
            },
        ));
        let session_backend = Arc::clone(&backend);
        let loading = Arc::clone(&backend);
        let decoding = Arc::clone(&codec);
        let load = Box::new(move || {
            let backend = Arc::clone(&loading);
            let codec = Arc::clone(&decoding);
            Box::pin(async move {
                let BackendSnapshot { revision, bytes } = backend
                    .load_revisioned()
                    .await
                    .map_err(|error| Failure::new(Operation::Load, None, error))?;
                let decoded = bytes
                    .as_deref()
                    .map(|bytes| codec.decode(bytes))
                    .transpose()
                    .map_err(|error| Failure::new(Operation::Decode, None, error));
                Ok(Loaded {
                    revision,
                    bytes,
                    decoded,
                })
            }) as OwnedFuture<_>
        });
        let save = Box::new(move |value, expected: Storage::Revision, revision| {
            let backend = Arc::clone(&backend);
            let codec = Arc::clone(&codec);
            Box::pin(async move {
                let bytes = codec
                    .encode_owned(value)
                    .map_err(|error| Failure::new(Operation::Encode, Some(revision), error))?;
                match backend
                    .compare_and_save(expected, bytes)
                    .await
                    .map_err(|error| Failure::new(Operation::Save, Some(revision), error))?
                {
                    CompareSave::Saved(revision) => Ok(Saved::Committed(revision)),
                    CompareSave::Conflict(BackendSnapshot {
                        revision: external,
                        bytes,
                    }) => {
                        let decoded = bytes
                            .as_deref()
                            .map(|bytes| codec.decode(bytes))
                            .transpose()
                            .map_err(|error| {
                                Failure::new(Operation::Decode, Some(revision), error)
                            });
                        Ok(Saved::Conflict(SharedConflict {
                            revision: external,
                            bytes,
                            decoded,
                        }))
                    }
                }
            }) as OwnedFuture<_>
        });
        SharedDocument::assembled(seed, load, save, decode, session_backend)
    }
}

impl<Value: Send + 'static, Revision: Send + 'static> SharedDocument<Value, Revision> {
    /// Pairs seed state, erased backend operations and their external lifetime owner.
    fn assembled<Storage: BackendSession>(
        seed: Value,
        load: Box<Load<Value, Revision>>,
        save: Box<Save<Value, Revision>>,
        decode: Decode<Value, Revision>,
        backend: Arc<Storage>,
    ) -> (SharedDocumentState<Value, Revision>, Self) {
        let binding = Arc::new(Binding { load, save, decode });
        let session = SharedDocumentSession::new(
            backend,
            Some(Arc::clone(&binding) as Arc<dyn Any + Send + Sync>),
        );
        let reducer = Self {
            transitions: Transitions::new(),
            binding,
            session,
        };
        (reducer.state(seed), reducer)
    }

    /// Retains this reducer's exact backend/session ownership before Store construction.
    #[must_use]
    pub fn session(&self) -> SharedDocumentSession {
        self.session.clone()
    }

    /// Creates another explicitly bound state for this exact resource/session.
    ///
    /// Distinct child generations may instead use a new constructor's state and
    /// retain that constructor's session outside State. The child interpreter
    /// always uses the state's supplied binding, never a lookup by logical ID.
    #[must_use]
    pub fn state(&self, seed: Value) -> SharedDocumentState<Value, Revision> {
        SharedDocumentState {
            binding: Arc::downgrade(&self.binding),
            session: Arc::downgrade(&self.session.inner),
            document: Transitions::state(seed),
            loading: None,
            last_save: None,
            load_started_after: None,
            deferred: None,
            load_error: None,
            backend_revision: None,
            revisioned: matches!(&self.binding.decode, Decode::Revisioned(_)),
            conflict: None,
            present: false,
            reply: None,
            subscribers: Vec::new(),
            producers: Vec::new(),
        }
    }
}

impl<Value, Revision> fmt::Debug for SharedDocument<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDocument").finish_non_exhaustive()
    }
}
