//! Connects live database queries to RCA effects or read-only shared values.
//!
//! Use a [`QuerySlot`] when a feature needs actions for a query. Obtain the
//! database from the application's dependencies and return the slot's effect
//! from the reducer. Only the effect owns the subscription. Cloning feature
//! state shares its current immutable answer, not its subscription.
//!
//! To read live answers without sending actions, use [`LiveField::shared_reader`]
//! for a replaceable query or [`Observation::into_shared`] for a fixed one.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock, Weak};

use ::rca::{Effect, Shared, SharedReader};

use crate::observation::RefreshHandle;
use crate::{Database, Error, FieldReader, LiveField, Observation, QueryState, Request};

/// Identifies one binding by allocation, even across equal requests or remounts.
///
/// The effect holds the only strong reference. Snapshots and delivered actions
/// retain identity, but cannot refresh a retired slot through a same-key sibling.
#[derive(Clone)]
struct Binding {
    /// The allocation identifies this binding before its first read completes.
    refresh: Weak<OnceLock<RefreshHandle>>,
}

impl PartialEq for Binding {
    fn eq(&self, other: &Self) -> bool {
        self.refresh.ptr_eq(&other.refresh)
    }
}

impl Eq for Binding {}

impl Hash for Binding {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.refresh.as_ptr().hash(state);
    }
}

/// Carries one observation state and the identity of its originating slot binding.
///
/// Route this value through an application action and pass it to
/// [`QuerySlot::apply`]. An old delivery cannot update a replacement binding.
#[derive(PartialEq, Eq)]
pub struct QueryUpdate<T> {
    /// Identifies the binding which produced this action, not its SQL request.
    binding: Binding,
    /// Retains the result as it was delivered, independently of later changes.
    state: QueryState<T>,
    /// Registration failed, or this is the final state of the observation.
    finished: bool,
}

impl<T> QueryUpdate<T> {
    /// Borrows the delivered answer or failure without accepting it into the slot.
    #[must_use]
    pub const fn state(&self) -> &QueryState<T> {
        &self.state
    }
}

impl<T> Clone for QueryUpdate<T> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            state: self.state.clone(),
            finished: self.finished,
        }
    }
}

impl<T> fmt::Debug for QueryUpdate<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryUpdate")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// Holds a feature's visible query state without owning a database subscription.
///
/// A slot is idle until the reducer calls [`replace`](Self::replace) or
/// [`replace_latest`](Self::replace_latest). Return the resulting effect from
/// the reducer so RCA owns the subscription in the feature's scope. On a
/// delivered action, call [`apply`](Self::apply) before acting on its answer.
///
/// Clones are snapshots, not separately mounted features. Start each new child
/// with a fresh idle slot. Slot equality compares status and answer, never the
/// internal binding identity.
pub struct QuerySlot<T> {
    /// Selects which deliveries the feature may still accept.
    binding: Option<Binding>,
    /// Keeps the last accepted result after an owner closes.
    state: Option<QueryState<T>>,
}

impl<T> QuerySlot<T> {
    /// Creates an idle slot without running a query.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            binding: None,
            state: None,
        }
    }

    /// Returns whether no query is selected and no result is on display.
    #[must_use]
    pub const fn is_idle(&self) -> bool {
        self.binding.is_none() && self.state.is_none()
    }

    /// Returns whether the slot is waiting for its first delivery.
    #[must_use]
    pub const fn is_loading(&self) -> bool {
        self.binding.is_some() && self.state.is_none()
    }

    /// Borrows the last accepted delivery without reading the database.
    ///
    /// Returns `None` for both idle and loading slots.
    #[must_use]
    pub const fn state(&self) -> Option<&QueryState<T>> {
        self.state.as_ref()
    }

    /// Accepts the delivery only if it belongs to this slot's current binding.
    ///
    /// Closing or replacing the slot rejects its old deliveries. If the database
    /// closes first, the slot accepts its matching final delivery, then rejects
    /// further updates from that binding. A rejected update leaves the slot unchanged.
    pub fn apply(&mut self, update: &QueryUpdate<T>) -> bool {
        if self.binding.as_ref() != Some(&update.binding) {
            return false;
        }
        if update.finished {
            // A closed lease or a rejected registration can produce no more states.
            self.binding = None;
        }
        self.state = Some(update.state.clone());
        true
    }

    /// Re-evaluates the current binding without clearing its visible state.
    ///
    /// Return the effect from the reducer. It finishes after the database has
    /// processed the request; the observation effect delivers any changed state
    /// separately. A loading slot is already waiting for its first result:
    /// this method schedules no extra read. An idle or retired slot does no work.
    #[must_use]
    pub fn refresh<A>(&self) -> Effect<A> {
        let (Some(binding), Some(_)) = (&self.binding, &self.state) else {
            return Effect::none();
        };
        let weak = Weak::clone(&binding.refresh);
        Effect::future(async move {
            if let Some(handle) = weak.upgrade().and_then(|live| live.get().cloned()) {
                handle.refresh().await;
            }
            None
        })
        .cancellable(binding.clone())
    }

    /// Clears the slot immediately and cancels its observation when the effect runs.
    #[must_use]
    pub fn close<A>(&mut self) -> Effect<A> {
        self.state = None;
        self.binding
            .take()
            .map_or_else(Effect::none, Effect::cancel)
    }
}

impl<T: Send + Sync + 'static> QuerySlot<T> {
    /// Starts a new binding and suppresses equal successful answers.
    ///
    /// Even replacing the same request clears the current answer and enters
    /// loading. For a new evaluation without clearing, use [`Self::refresh`].
    /// Registration failures also arrive as tagged actions.
    #[must_use]
    pub fn replace<R, A>(
        &mut self,
        db: Database,
        request: R,
        action: impl FnMut(QueryUpdate<T>) -> A + Send + 'static,
    ) -> Effect<A>
    where
        R: Request<Output = T> + Eq + Hash,
        T: Eq,
        A: Send + 'static,
    {
        self.start(async move { db.observe(request).await }, action)
    }

    /// Starts a new binding that can deliver equal or non-comparable answers.
    ///
    /// The consumer sees the latest published state and can skip intermediate
    /// answers. Neither cloning nor comparing the result type is required.
    #[must_use]
    pub fn replace_latest<R, A>(
        &mut self,
        db: Database,
        request: R,
        action: impl FnMut(QueryUpdate<T>) -> A + Send + 'static,
    ) -> Effect<A>
    where
        R: Request<Output = T> + Eq + Hash,
        A: Send + 'static,
    {
        self.start(async move { db.observe_latest(request).await }, action)
    }

    /// Transfers observation to the new binding and tags responses before dispatch.
    fn start<A: Send + 'static>(
        &mut self,
        register: impl Future<Output = Result<Observation<T>, Error>> + Send + 'static,
        mut action: impl FnMut(QueryUpdate<T>) -> A + Send + 'static,
    ) -> Effect<A> {
        self.state = None;
        let live = Arc::new(OnceLock::new());
        let binding = Binding {
            refresh: Arc::downgrade(&live),
        };
        let old = self.binding.replace(binding.clone());
        let id = binding.clone();
        let observe = Effect::run(move |send| async move {
            let mut lease = match register.await {
                Ok(lease) => lease,
                Err(error) => {
                    let update = QueryUpdate {
                        binding,
                        state: QueryState::Failed(error, None),
                        finished: true,
                    };
                    let _ = send.send(action(update)).await;
                    return;
                }
            };
            // This effect is the sole initialiser, before sending its first action.
            live.get_or_init(|| lease.refresh_handle());
            while let Some(state) = lease.next().await {
                let update = QueryUpdate {
                    binding: binding.clone(),
                    finished: matches!(state, QueryState::Closed(..)),
                    state,
                };
                if send.send(action(update)).await.is_err() {
                    break;
                }
            }
        })
        .cancellable(id);
        // The triggering action may belong to the old binding, or to a sibling
        // binding. Its cancellation must not end this subscription. Explicit
        // wrappers, the root task, structural scope and Store still own the work.
        match old {
            Some(old) => Effect::merge([Effect::cancel(old), observe]),
            None => observe,
        }
        .without_inherited_cancellation()
    }
}

impl<T> Default for QuerySlot<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for QuerySlot<T> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            state: self.state.clone(),
        }
    }
}

impl<T: PartialEq> PartialEq for QuerySlot<T> {
    fn eq(&self, other: &Self) -> bool {
        self.is_loading() == other.is_loading() && self.state == other.state
    }
}

impl<T: Eq> Eq for QuerySlot<T> {}

impl<T> fmt::Debug for QuerySlot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuerySlot")
            .field("loading", &self.is_loading())
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl<T> Observation<T> {
    /// Moves this lease into a read-only shared handle without starting another query.
    ///
    /// Use `reader.read(Observation::snapshot)` to copy the current state, or
    /// clone the reader to share this same subscription. Dropping the last
    /// reader releases the lease. No forwarding task or Store action is involved.
    #[must_use]
    #[expect(
        clippy::missing_panics_doc,
        reason = "a freshly constructed private binding cannot be busy or poisoned"
    )]
    pub fn into_shared(self) -> SharedReader<Self> {
        Shared::new(self)
            .reader()
            .expect("a fresh private shared binding is accessible")
    }
}

impl<T> LiveField<T> {
    /// Captures a stable field reader for an RCA feature without sending result actions.
    ///
    /// Use `reader.read(FieldReader::snapshot)` for the current state. For an
    /// independent asynchronous position, use `reader.read(Clone::clone)`, then
    /// await [`FieldReader::next`]. The shared binding itself never changes.
    #[must_use]
    #[expect(
        clippy::missing_panics_doc,
        reason = "a freshly constructed private binding cannot be busy or poisoned"
    )]
    pub fn shared_reader(&self) -> SharedReader<FieldReader<T>> {
        Shared::new(self.reader())
            .reader()
            .expect("a fresh private shared binding is accessible")
    }
}
