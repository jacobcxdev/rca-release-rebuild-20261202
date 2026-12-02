//! Routes keys and producer observations through the exact attached document and session.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::error::Error;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use rca_core::{
    Effect, ScopedStore, SharedKey, SharedKeyIdentity, SharedLoadContext, SharedReaderKey,
    SharedSubscribeContext, SharedSubscriber, WeakScopedStore,
};

use super::{
    Capture, DocumentSubscription, DocumentSubscriptionStatus, LoadToken, PendingProducer,
    PendingRegistration, ProducerDelivery, ProducerTerminal, Registration, SessionCloseError,
    SessionFailure, SessionInner, SharedDocumentAction, SharedDocumentSession, SharedDocumentState,
    SharedKind,
};
use crate::document::{Cause, capture};
use crate::receipt::channel;
use crate::{
    BackendSnapshot, NoBackendRevision, SharedProducer, SharedSubscription, SharedUpdate,
    SharedUpdates,
};

/// Keeps the store alive while an external owner submits document actions.
type DocumentRoute<Value, Revision> =
    ScopedStore<SharedDocumentState<Value, Revision>, SharedDocumentAction<Value, Revision>>;
/// Lets keys submit actions without extending the store's lifetime.
type WeakDocumentRoute<Value, Revision> =
    WeakScopedStore<SharedDocumentState<Value, Revision>, SharedDocumentAction<Value, Revision>>;
/// Separates routing, persistence and producer failures without exposing exhaustive variants.
#[derive(Clone, Copy, Debug)]
pub(super) enum KeyErrorKind {
    /// The original route or delivery task no longer exists.
    Ended,
    /// Immediate actor admission failed because its queue was full.
    Full,
    /// The original session no longer accepts requests.
    Closed,
    /// The route now refers to a state owned by another session.
    WrongSession,
    /// A newer reload replaced this caller's request.
    Superseded,
    /// The caller or registration explicitly revoked delivery.
    Cancelled,
    /// Loading or decoding failed, or a snapshot used the wrong revision mode.
    Load,
    /// The captured persistence barrier failed.
    Save,
    /// The shared value was busy or poisoned during publication.
    Access,
    /// An external revision conflicts with pending local edits.
    Conflict,
    /// The external producer reported a failure.
    Producer,
}

/// Reports typed attachment, reload, persistence or subscription-delivery failure.
///
/// Display includes a stack trace when Rust's backtrace settings enable capture.
/// It never formats an original cause. Explicit cause access can reveal sensitive data.
#[derive(Clone)]
pub struct DocumentKeyError {
    /// Stable failure category inspected through the public predicates.
    pub(super) kind: KeyErrorKind,
    /// Shares captured diagnostics without allocating for a disabled local trace.
    context: KeyErrorContext,
}

/// Shares diagnostics without allocating a second owner around a typed cause.
#[derive(Clone)]
enum KeyErrorContext {
    /// A local lifecycle result has a capture site but no external cause.
    Trace(
        /// Captured trace shared by clones; disabled or unsupported capture needs no owner.
        Option<Arc<Backtrace>>,
    ),
    /// An external failure stores its original type beside the trace.
    Cause(
        /// Original error and trace share this single allocation.
        Arc<dyn Cause>,
    ),
}

impl DocumentKeyError {
    /// Records a local routing or lifecycle failure without an external cause.
    pub(super) fn new(kind: KeyErrorKind) -> Self {
        let trace = Backtrace::capture();
        Self {
            kind,
            context: KeyErrorContext::Trace(
                (trace.status() == BacktraceStatus::Captured).then(|| Arc::new(trace)),
            ),
        }
    }

    /// Retains a typed boundary failure without formatting its potentially sensitive payload.
    pub(super) fn caused(kind: KeyErrorKind, source: impl Error + Send + Sync + 'static) -> Self {
        Self {
            kind,
            context: KeyErrorContext::Cause(capture(source)),
        }
    }

    /// Borrows the trace captured once at the original failure boundary.
    fn backtrace(&self) -> Option<&Backtrace> {
        match &self.context {
            KeyErrorContext::Trace(trace) => trace.as_deref(),
            KeyErrorContext::Cause(cause) => Some(cause.backtrace()),
        }
    }

    /// Reports loss of the original captured route, without renewing its generation.
    #[must_use]
    pub const fn is_ended(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Ended)
    }

    /// Reports immediate admission pressure rather than successful registration.
    #[must_use]
    pub const fn is_full(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Full)
    }

    /// Reports a fenced or incorrectly paired document session.
    #[must_use]
    pub const fn is_session(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Closed | KeyErrorKind::WrongSession)
    }

    /// Reports a load superseded by a more recently started load.
    #[must_use]
    pub const fn is_superseded(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Superseded)
    }

    /// Reports explicit delivery cancellation, not physical quiescence.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Cancelled)
    }

    /// Reports Busy or Poisoned access without silently discarding the delivery failure.
    #[must_use]
    pub const fn is_shared_access(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Access)
    }

    /// Reports external revision evidence conflicting with pending local edits.
    #[must_use]
    pub const fn is_conflict(&self) -> bool {
        matches!(self.kind, KeyErrorKind::Conflict)
    }

    /// Returns the original typed cause when the failure crossed an external boundary.
    #[must_use]
    pub fn error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
        match &self.context {
            KeyErrorContext::Trace(_) => None,
            KeyErrorContext::Cause(cause) => Some(cause.error()),
        }
    }
}

impl fmt::Debug for DocumentKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentKeyError")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for DocumentKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "document key {:?} failed", self.kind)?;
        if let Some(backtrace) = self.backtrace()
            && backtrace.status() == BacktraceStatus::Captured
        {
            write!(f, "\n{backtrace}")?;
        }
        Ok(())
    }
}

impl Error for DocumentKeyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.error().map(|source| source as _)
    }
}
/// Retains an explicit captured document route outside feature State.
///
/// The capture closure must produce an independent snapshot; Clone alone does
/// not imply independence. Keys retain only weak route/session references. The
/// final owner of this captured route ends attachment even if the root lives.
///
/// # Examples
///
/// Retain the exact session before constructing the Store. Load through the
/// key, await the original save receipt through `SharedKey::save`, then close
/// the owner before constructing a replacement session for the same storage.
///
/// This example imports `rca-core` and `rca-persistence` directly, without optional features.
/// The caller supplies the runtime, backend session, and codec.
///
/// ```
/// use rca_core::{ActionPath, Runtime, SharedKey, SharedKeyIdentity, SharedKeyCache,
///     StatePath, Store};
/// use rca_persistence::{BackendSession, Codec, SharedDocument, SharedDocumentAction,
///     SharedDocumentOwner, SharedDocumentState};
///
/// async fn persist<B: BackendSession, C: Codec<u32>>(runtime: Runtime, backend: B, codec: C) {
///     let (state, reducer) = SharedDocument::new(0, backend, codec);
///     let session = reducer.session();
///     let store = Store::new(state, reducer, runtime);
///     let route = store.scope(
///         StatePath::new(|s: &SharedDocumentState<u32>| s, |s| s),
///         ActionPath::new(|a: &SharedDocumentAction<u32>| Some(a), |a| a),
///     );
///     let owner = SharedDocumentOwner::new(route, |value: &u32| *value, session);
///     // Include the backend/resource identity when the cache serves multiple stores.
///     let key = owner.key(SharedKeyIdentity::new::<C>("settings/session-1", "v1"));
///     let cache = SharedKeyCache::new();
///     let shared = cache.shared(key.clone(), || 0).await.unwrap();
///     key.save(&42).await.unwrap();
///     assert_eq!(shared.read(|value| *value).unwrap(), 42);
///     owner.close().await.unwrap();
///     store.shutdown().await.unwrap();
/// }
/// ```
pub struct SharedDocumentOwner<Value, Revision = NoBackendRevision> {
    /// Strong captured route used only by this owner, not by its keys.
    route: DocumentRoute<Value, Revision>,
    /// Snapshot policy shared with keys and subscriptions.
    capture: Arc<Capture<Value>>,
    /// Exact physical-work owner paired with the captured document state.
    session: SharedDocumentSession,
}

impl<Value, Revision> SharedDocumentOwner<Value, Revision> {
    /// Pairs an exact captured route, explicit independent capture and its reducer session.
    pub fn new(
        route: DocumentRoute<Value, Revision>,
        capture: impl Fn(&Value) -> Value + Send + Sync + 'static,
        session: SharedDocumentSession,
    ) -> Self {
        Self {
            route,
            capture: Arc::new(capture),
            session,
        }
    }

    /// Creates a weak typed key for this exact document owner and resource identity.
    #[must_use]
    pub fn key(&self, identity: SharedKeyIdentity) -> DocumentKey<Value, Revision> {
        DocumentKey {
            route: self.route.downgrade(),
            session: Arc::downgrade(&self.session.inner),
            capture: Arc::clone(&self.capture),
            identity,
            registrations: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Reads live subscription outcomes even when the cache erases its retained guard.
    ///
    /// # Panics
    /// Panics if the registration metadata lock was poisoned.
    #[must_use]
    pub fn subscription_statuses(
        &self,
        key: &DocumentKey<Value, Revision>,
    ) -> Vec<DocumentSubscriptionStatus> {
        if !Weak::ptr_eq(&key.session, &Arc::downgrade(&self.session.inner)) {
            return Vec::new();
        }
        let registrations: Vec<_> = {
            let mut registrations = key
                .registrations
                .lock()
                .expect("document key subscriptions poisoned");
            registrations.retain(|registration| registration.strong_count() > 0);
            registrations.iter().filter_map(Weak::upgrade).collect()
        };
        registrations
            .iter()
            .map(|registration| registration.status())
            .collect()
    }
}

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static>
    SharedDocumentOwner<Value, Revision>
{
    /// Attaches bounded change notifications to real backend reloads on this captured route.
    ///
    /// Both present and absent notifications request a fresh backend observation;
    /// they are hints, not replacement storage values. Initial notification,
    /// coalesced latest notification and terminal outcome remain distinct. The
    /// start callback supplies actual producer join, retained by this session.
    ///
    /// # Errors
    /// Rejects fenced admission or an ended/full original route. Later actor
    /// rejection and typed delivery/producer errors remain visible on the guard.
    ///
    /// # Panics
    /// Propagates a start/cancellation callback panic or poisoned control lock.
    /// If `start` panics before returning its join, it remains responsible for
    /// any work it has started. The session cannot join work it never received.
    pub fn observe_changes<ProducerError, Start, Cancel, Join>(
        &self,
        start: Start,
    ) -> Result<DocumentSubscription, DocumentKeyError>
    where
        ProducerError: Error + Send + Sync + 'static,
        Start: FnOnce(SharedProducer<(), ProducerError>) -> (SharedUpdate<()>, Cancel, Join),
        Cancel: FnOnce() + Send + 'static,
        Join: Future<Output = Result<(), ProducerError>> + Send + 'static,
    {
        self.observe_updates(start, |_| None)
    }

    /// Observes snapshots captured by the producer. Use `Present(snapshot)` even for revisioned absence:
    /// `snapshot.bytes = None` retains the deletion's genuine revision.
    /// Supply `revision = None` for a plain document. A revisioned document requires
    /// `Some(revision)` and reports a typed error if the revision is missing.
    /// Initial, bounded latest, terminal outcome and physical join stay separate.
    /// If the actor acknowledges a local save after registration starts, it reads the backend
    /// for each subsequent valid snapshot from that registration, even one with a revision.
    /// Register again to accept captured snapshots without those reads.
    ///
    /// # Errors
    /// Returns immediate admission failures. Later failures are on the guard.
    ///
    /// # Panics
    /// Propagates callback panics or poisoned control locks.
    /// If `start` panics before returning its join, it remains responsible for
    /// any work it has started. The session cannot join work it never received.
    pub fn observe_snapshots<ProducerError, Start, Cancel, Join>(
        &self,
        start: Start,
    ) -> Result<DocumentSubscription, DocumentKeyError>
    where
        ProducerError: Error + Send + Sync + 'static,
        Start: FnOnce(
            SharedProducer<BackendSnapshot<Option<Revision>>, ProducerError>,
        ) -> (
            SharedUpdate<BackendSnapshot<Option<Revision>>>,
            Cancel,
            Join,
        ),
        Cancel: FnOnce() + Send + 'static,
        Join: Future<Output = Result<(), ProducerError>> + Send + 'static,
    {
        self.observe_updates(start, |update| {
            Some(match update {
                SharedUpdate::Present(snapshot) => snapshot,
                SharedUpdate::Absent => BackendSnapshot {
                    revision: None,
                    bytes: None,
                },
            })
        })
    }

    /// Reserves the physical join before transferring the producer's delivery effect.
    pub(super) fn observe_updates<Item, ProducerError, Start, Cancel, Join, Map>(
        &self,
        start: Start,
        map: Map,
    ) -> Result<DocumentSubscription, DocumentKeyError>
    where
        Item: Send + 'static,
        ProducerError: Error + Send + Sync + 'static,
        Start: FnOnce(SharedProducer<Item, ProducerError>) -> (SharedUpdate<Item>, Cancel, Join),
        Cancel: FnOnce() + Send + 'static,
        Join: Future<Output = Result<(), ProducerError>> + Send + 'static,
        Map: Fn(SharedUpdate<Item>) -> Option<BackendSnapshot<Option<Revision>>> + Send + 'static,
    {
        let admission = self.session.admit()?;
        let captured_after = self.session.inner.saved_epoch.load(Ordering::Acquire);
        let (mut updates, join) = SharedUpdates::activate(start);
        let registration = Registration::new();
        *registration
            .provider
            .lock()
            .expect("document provider poisoned") = Some(updates.subscription());
        admission.attach(
            &registration,
            Box::pin(async move { join.await.map_err(SessionFailure::new) }),
        );
        let cancelling = Arc::clone(&registration);
        let cancellation = SharedSubscription::new(move || cancelling.cancel());
        let mut delivery = ProducerDelivery {
            registration: Arc::clone(&registration),
            completed: false,
        };
        let session = Arc::downgrade(&self.session.inner);
        let capture = Arc::clone(&self.capture);
        let effect = Effect::run(move |sender| async move {
            let outcome = loop {
                match updates.next().await {
                    Ok(Some(update)) => {
                        if !delivery.registration.active.load(Ordering::Acquire) {
                            return;
                        }
                        let (reply, response) = async_channel::bounded(1);
                        if sender
                            .send(SharedDocumentAction(SharedKind::ExternalLoad {
                                session: Weak::clone(&session),
                                registration: Arc::downgrade(&delivery.registration),
                                reply,
                                capture: Arc::clone(&capture),
                                snapshot: map(update).map(|snapshot| (captured_after, snapshot)),
                            }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        match response.recv().await {
                            // A newer explicit reload owns the observation now. Its
                            // result cannot be overwritten by this old producer turn.
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) if error.is_superseded() => {}
                            Ok(Err(error)) => break Err(error),
                            Err(_) => return,
                        }
                    }
                    Ok(None) => break Ok(()),
                    Err(error) => {
                        break Err(error.into_failure().map_or_else(
                            || DocumentKeyError::new(KeyErrorKind::Cancelled),
                            |error| DocumentKeyError::caused(KeyErrorKind::Producer, error),
                        ));
                    }
                }
            };
            let terminal = ProducerTerminal {
                registration: Arc::clone(&delivery.registration),
                outcome,
            };
            if sender
                .send(SharedDocumentAction(SharedKind::ProducerTerminal {
                    session,
                    terminal,
                }))
                .await
                .is_ok()
            {
                delivery.completed = true;
            }
            drop(delivery);
        });
        let action = SharedDocumentAction(SharedKind::Observe {
            session: Arc::downgrade(&self.session.inner),
            pending: PendingProducer {
                registration: Arc::clone(&registration),
                effect: Mutex::new(Some(Box::new(effect))),
            },
        });
        let _ = self.route.try_send(action).map_err(|error| {
            DocumentKeyError::new(if error.is_full() {
                KeyErrorKind::Full
            } else {
                KeyErrorKind::Ended
            })
        })?;
        Ok(DocumentSubscription {
            cancellation,
            registration,
        })
    }

    /// Fences this attachment, aborts actor delivery and joins its exact external session.
    ///
    /// This is not a flush or rollback; persist with a captured receipt first.
    /// If the captured route now contains a replacement document, that document
    /// is not aborted. This owner still joins its own original session.
    ///
    /// # Errors
    /// Returns original physical join failures after all joins finish. An ended
    /// captured scope requires no replacement route and never renews authority.
    ///
    /// # Panics
    /// Has the same callback, join and lock panic contract as
    /// [`SharedDocumentSession::close`].
    pub async fn close(&self) -> Result<(), SessionCloseError> {
        self.session.inner.fence();
        let _ = self
            .route
            .send(SharedDocumentAction(SharedKind::OwnerClose {
                session: Arc::downgrade(&self.session.inner),
            }))
            .await;
        self.session.close().await
    }
}
impl<Value, Revision> fmt::Debug for SharedDocumentOwner<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDocumentOwner")
            .finish_non_exhaustive()
    }
}

/// Routes key operations through a weak captured document owner, never a logical lookup.
///
/// If the caller drops an unfinished [`SharedReaderKey::load`] future, that load immediately loses permission to publish its result.
/// The key also tries to notify the actor. A full actor queue cannot restore that permission.
/// Dropping the future does not undo a result the actor already published.
/// Backend I/O can continue. [`SharedDocumentSession::close`] waits for that work.
///
/// Subscription setup admits an actor action; it does not acknowledge delivery.
/// In that action's turn, the actor recaptures its current present value and
/// installs the registration without an intervening actor action. This closes
/// the cache's load/register gap for the actor's current present value, not for
/// every intermediate backend event. Backend observation has its own continuity
/// contract. Absence preserves the cached value and is exposed in subscription
/// status; it does not restore the seed or deliver a deletion value.
///
/// Inspect [`SharedDocumentOwner::subscription_statuses`] for post-admission
/// failures such as busy value access. Admission failure returns directly from
/// subscription setup. Neither outcome proves physical backend join; the
/// explicit session retains that responsibility.
pub struct DocumentKey<Value, Revision = NoBackendRevision> {
    /// Captured route that cannot keep the store alive or acquire a replacement generation.
    route: WeakDocumentRoute<Value, Revision>,
    /// Exact session that owns this key's resource binding.
    session: Weak<SessionInner>,
    /// Copies values before save admission and after load acceptance.
    capture: Arc<Capture<Value>>,
    /// Caller-supplied cache identity, separate from session and scope identities.
    identity: SharedKeyIdentity,
    /// Weak registrations used to inspect guards retained inside a shared cache.
    registrations: Arc<Mutex<Vec<Weak<Registration>>>>,
}

impl<Value, Revision> Clone for DocumentKey<Value, Revision> {
    fn clone(&self) -> Self {
        Self {
            route: self.route.clone(),
            session: Weak::clone(&self.session),
            capture: Arc::clone(&self.capture),
            identity: self.identity.clone(),
            registrations: Arc::clone(&self.registrations),
        }
    }
}
impl<Value, Revision> fmt::Debug for DocumentKey<Value, Revision> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentKey").finish_non_exhaustive()
    }
}

/// Revokes a key load when its future ends without receiving a result.
struct LoadCancellation<Value, Revision> {
    /// Weak route for the best-effort cancellation action.
    route: WeakDocumentRoute<Value, Revision>,
    /// Prevents cancellation from affecting a replacement document session.
    session: Weak<SessionInner>,
    /// Immediate commit authority, revoked even if the actor queue is full.
    token: Arc<LoadToken>,
    /// Suppresses cancellation after the original result reaches its caller.
    completed: bool,
}

impl<Value, Revision> Drop for LoadCancellation<Value, Revision> {
    fn drop(&mut self) {
        if !self.completed {
            self.token.cancel();
            if let Some(route) = self.route.upgrade() {
                let _ = route.try_send(SharedDocumentAction(SharedKind::KeyCancel {
                    session: Weak::clone(&self.session),
                    token: Arc::clone(&self.token),
                }));
            }
        }
    }
}

impl<Value, Revision> DocumentKey<Value, Revision> {
    /// Resolves the original route only while its original session remains open.
    fn route(&self) -> Result<DocumentRoute<Value, Revision>, DocumentKeyError> {
        let route = self
            .route
            .upgrade()
            .ok_or_else(|| DocumentKeyError::new(KeyErrorKind::Ended))?;
        let session = self
            .session
            .upgrade()
            .ok_or_else(|| DocumentKeyError::new(KeyErrorKind::Closed))?;
        if !session.open.load(Ordering::Acquire) {
            return Err(DocumentKeyError::new(KeyErrorKind::Closed));
        }
        Ok(route)
    }
}

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static> SharedReaderKey
    for DocumentKey<Value, Revision>
{
    type Value = Value;
    type Error = DocumentKeyError;
    type Subscription = DocumentSubscription;

    fn identity(&self) -> SharedKeyIdentity {
        self.identity.clone()
    }

    fn load(
        &self,
        _: SharedLoadContext<'_, Value>,
    ) -> impl Future<Output = Result<Option<Value>, DocumentKeyError>> + Send {
        let route = self.route();
        let session = Weak::clone(&self.session);
        let capture = Arc::clone(&self.capture);
        let token = Arc::new(LoadToken::new());
        let mut cancellation = LoadCancellation {
            route: self.route.clone(),
            session: Weak::clone(&session),
            token: Arc::clone(&token),
            completed: false,
        };
        async move {
            let route = route?;
            let (reply, response) = async_channel::bounded(1);
            let _ = route
                .send(SharedDocumentAction(SharedKind::KeyLoad {
                    session,
                    token,
                    reply,
                    capture,
                }))
                .await
                .map_err(|_ended| DocumentKeyError::new(KeyErrorKind::Ended))?;
            drop(route);
            let result = response
                .recv()
                .await
                .map_err(|_closed| DocumentKeyError::new(KeyErrorKind::Ended))?;
            cancellation.completed = true;
            drop(cancellation);
            result
        }
    }

    fn subscribe(
        &self,
        _: SharedSubscribeContext,
        subscriber: SharedSubscriber<Value>,
    ) -> Result<DocumentSubscription, DocumentKeyError> {
        let route = self.route()?;
        let registration = Registration::new();
        let cancelling = Arc::clone(&registration);
        let cancellation = SharedSubscription::new(move || cancelling.cancel());
        let pending = PendingRegistration {
            registration: Arc::clone(&registration),
            subscriber,
            capture: Arc::clone(&self.capture),
        };
        let action = SharedDocumentAction(SharedKind::Subscribe {
            session: Weak::clone(&self.session),
            pending,
        });
        let _ = route.try_send(action).map_err(|error| {
            DocumentKeyError::new(if error.is_full() {
                KeyErrorKind::Full
            } else {
                KeyErrorKind::Ended
            })
        })?;
        let mut registrations = self
            .registrations
            .lock()
            .expect("document key subscriptions poisoned");
        registrations.retain(|registration| registration.strong_count() > 0);
        registrations.push(Arc::downgrade(&registration));
        drop(registrations);
        Ok(DocumentSubscription {
            cancellation,
            registration,
        })
    }
}

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static> SharedKey
    for DocumentKey<Value, Revision>
{
    fn save(&self, value: &Value) -> impl Future<Output = Result<(), DocumentKeyError>> + Send {
        let value = (self.capture)(value);
        let route = self.route();
        let session = Weak::clone(&self.session);
        async move {
            let route = route?;
            let (reply, receipt) = channel();
            let _ = route
                .send(SharedDocumentAction(SharedKind::KeySave {
                    session,
                    value,
                    reply,
                }))
                .await
                .map_err(|_ended| DocumentKeyError::new(KeyErrorKind::Ended))?;
            drop(route);
            receipt
                .await
                .map(|_| ())
                .map_err(|error| DocumentKeyError::caused(KeyErrorKind::Save, error))
        }
    }
}
