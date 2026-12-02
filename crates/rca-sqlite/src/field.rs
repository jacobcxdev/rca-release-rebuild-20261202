//! Keeps a read-only field attached to the currently selected observation.

use std::fmt;
use std::future::poll_fn;
use std::hash::Hash;
use std::mem::{self, DropGuard};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;

use event_listener::Event;
use futures_channel::oneshot;

use crate::delivery::ValueEquality;
use crate::{Database, Error, Observation, QueryState, Request};

mod member;
#[doc(inline)]
pub use member::{MemberReader, MemberSnapshot, MemberStatus};

/// Describes a field without retaining its query or database.
#[derive(PartialEq, Eq)]
pub enum FieldState<T> {
    /// No request is selected. An idle field runs no SQL.
    Idle,
    /// A replacement request is registering; the old answer is no longer visible.
    Loading,
    /// Registration failed, so no observation exists to receive future changes.
    RegistrationFailed(Error),
    /// The registered observation has a result, a read failure, or a terminal state.
    Observed(QueryState<T>),
}

impl<T> FieldState<T> {
    /// Borrows the last successful answer, excluding any display placeholder.
    #[must_use]
    pub fn last_good(&self) -> Option<&Arc<T>> {
        match self {
            Self::Observed(state) => state.last_good(),
            _ => None,
        }
    }
}

impl<T> Clone for FieldState<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Idle => Self::Idle,
            Self::Loading => Self::Loading,
            Self::RegistrationFailed(error) => Self::RegistrationFailed(error.clone()),
            Self::Observed(state) => Self::Observed(state.clone()),
        }
    }
}

impl<T> fmt::Debug for FieldState<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Idle => f.write_str("Idle"),
            Self::Loading => f.write_str("Loading"),
            Self::RegistrationFailed(error) => {
                f.debug_tuple("RegistrationFailed").field(error).finish()
            }
            Self::Observed(state) => f.debug_tuple("Observed").field(state).finish(),
        }
    }
}

/// Owns a request that can change without replacing its readers.
///
/// Use a field when multiple consumers need an independently readable value,
/// not an action for each result. Start it idle, retain a [reader](Self::reader),
/// and await [replacement](Self::replace) when the query or its parameters change.
/// Clearing or dropping the field releases its subscription. Readers then see
/// idle, not a frozen answer. Save a [snapshot](FieldReader::snapshot) to keep an answer.
pub struct LiveField<T> {
    /// Survives in readers after this owner clears its last selection.
    shared: Arc<SharedField<T>>,
}

/// Reads the latest state across replacements without owning or changing the query.
///
/// Each new reader, including a clone, sees the current state first. After
/// that, [`next`](Self::next) may skip intermediate states if its caller falls
/// behind. A read or notification never starts a SQL query.
pub struct FieldReader<T> {
    /// Follows the same field rather than capturing one selected request.
    shared: Arc<SharedField<T>>,
    /// A binding change and a new publication are independently observable.
    seen: Option<(u64, u64)>,
}

impl<T> Clone for FieldReader<T> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            seen: None,
        }
    }
}

impl<T> fmt::Debug for LiveField<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveField").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for FieldReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FieldReader").finish_non_exhaustive()
    }
}

/// The field, not the number of reader handles, owns the active observation.
struct SharedField<T> {
    /// Protects the tag and registration as one unit.
    binding: Mutex<Binding<T>>,
    /// Wakes readers when the query selection changes, even before SQL finishes.
    changed: Event,
    /// Used only for display; never infers a key or causes a query.
    initial: Option<Arc<T>>,
}

/// Records which request may currently supply results.
struct Binding<T> {
    /// Every transition changes this tag, including two requests with equal keys.
    generation: u64,
    /// Holds the sole field-owned subscription after successful registration.
    selection: Selection<T>,
}

/// Represents the binding, including whether its owner can bind another request.
enum Selection<T> {
    /// No request or registration is active.
    Idle,
    /// Dropping this receiver retires an admitted lease even if its caller never polls again.
    Loading(oneshot::Receiver<Observation<T>>),
    /// Admission failed before an observation was available.
    Rejected(Error),
    /// Reads and wakes come directly from this observation's publisher.
    Active(Observation<T>),
    /// Ends outstanding waits after the final idle state.
    Dropped,
}

impl<T> Binding<T> {
    /// Advances the selection and returns the previous state for disposal outside the lock.
    fn replace(&mut self, next: Selection<T>) -> (u64, Selection<T>) {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("live field generation exhausted");
        (self.generation, mem::replace(&mut self.selection, next))
    }

    /// Copies only user-visible state, never the subscription.
    fn snapshot(&self) -> FieldState<T> {
        match &self.selection {
            Selection::Idle | Selection::Dropped => FieldState::Idle,
            Selection::Loading(_) => FieldState::Loading,
            Selection::Rejected(error) => FieldState::RegistrationFailed(error.clone()),
            Selection::Active(lease) => FieldState::Observed(lease.snapshot()),
        }
    }

    /// Samples the selected publisher while its identity is still protected.
    fn take(&self, seen: &mut Option<(u64, u64)>) -> Poll<Option<FieldState<T>>> {
        let revision = seen.and_then(|(tag, rev)| (tag == self.generation).then_some(rev));
        let (rev, state) = match &self.selection {
            Selection::Active(lease) => match lease.cursor.snapshot_since(revision) {
                Some((rev, state)) => (rev, FieldState::Observed(state)),
                None => return Poll::Pending,
            },
            Selection::Dropped if revision.is_some() => return Poll::Ready(None),
            _ if revision.is_some() => return Poll::Pending,
            _ => (0, self.snapshot()),
        };
        *seen = Some((self.generation, rev));
        Poll::Ready(Some(state))
    }
}

impl<T> SharedField<T> {
    /// Locks selection metadata. Release the guard before waking readers or dropping results.
    fn lock(&self) -> MutexGuard<'_, Binding<T>> {
        self.binding.lock().expect("live field lock poisoned")
    }

    /// Wakes readers only after an authorised transition has committed.
    fn install(&self, select: impl FnOnce(&mut Binding<T>) -> Option<Selection<T>>) -> bool {
        let retired = {
            let mut binding = self.lock();
            let Some(next) = select(&mut binding) else {
                return false;
            };
            binding.replace(next).1
        };
        self.changed.notify(usize::MAX);
        drop(retired);
        true
    }
}

impl<T> Default for LiveField<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> LiveField<T> {
    /// Creates an idle field with no display value and no database work.
    #[must_use]
    pub fn new() -> Self {
        Self::idle(None)
    }

    /// Creates an idle field with a fallback for display.
    ///
    /// Readers see this value whenever the current binding has no successful
    /// answer, including after [`Self::clear`]. It is not a query parameter or
    /// a successful SQL answer.
    #[must_use]
    pub fn with_initial(value: T) -> Self {
        Self::idle(Some(Arc::new(value)))
    }

    /// Constructs an unbound field without a database or a background task.
    fn idle(initial: Option<Arc<T>>) -> Self {
        Self {
            shared: Arc::new(SharedField {
                binding: Mutex::new(Binding {
                    generation: 0,
                    selection: Selection::Idle,
                }),
                changed: Event::new(),
                initial,
            }),
        }
    }

    /// Opens an independent read position that follows this field across replacements.
    #[must_use]
    pub fn reader(&self) -> FieldReader<T> {
        FieldReader {
            shared: Arc::clone(&self.shared),
            seen: None,
        }
    }

    /// Clears the visible result and releases the selected registration.
    pub fn clear(&self) {
        self.shared.install(|_| Some(Selection::Idle));
    }

    /// Re-evaluates the selected request without entering loading or discarding its answer.
    ///
    /// An idle, loading, or rejected field does no work. If replacement wins
    /// the race, this call returns the new field state without changing it.
    pub async fn refresh(&self) -> FieldState<T> {
        let (generation, evaluation) = {
            let binding = self.shared.lock();
            let Selection::Active(lease) = &binding.selection else {
                return binding.snapshot();
            };
            (binding.generation, lease.evaluation())
        };
        let state = evaluation.await;
        let current = self.shared.lock();
        if current.generation == generation {
            FieldState::Observed(state)
        } else {
            current.snapshot()
        }
    }
}

impl<T: Send + Sync + 'static> LiveField<T> {
    /// Selects a request and suppresses subsequent equal successful answers.
    ///
    /// The field enters loading when the future starts. Returns `true` if this
    /// registration installed an observation or a registration failure, and
    /// `false` if superseded. Dropping an unfinished future clears only its
    /// own loading state. Superseding a registration before the reader starts
    /// it skips the query. Work already started on the reader may finish;
    /// it cannot install an obsolete result. Use [`Self::refresh`] to keep
    /// the current answer.
    pub async fn replace<R>(&self, db: &Database, request: R) -> bool
    where
        R: Request<Output = T> + Eq + Hash,
        T: Eq,
    {
        self.register(db, request, Some(T::eq)).await
    }

    /// Selects a request whose successful answers need not implement equality.
    ///
    /// Uses the same replacement and cancellation rules as [`Self::replace`].
    pub async fn replace_latest<R>(&self, db: &Database, request: R) -> bool
    where
        R: Request<Output = T> + Eq + Hash,
    {
        self.register(db, request, None).await
    }

    /// Releases the previous lease before awaiting registration, and checks the tag on completion.
    async fn register<R: Request<Output = T> + Eq + Hash>(
        &self,
        db: &Database,
        request: R,
        equal: Option<ValueEquality<T>>,
    ) -> bool {
        // The field, not the calling future, receives the lease. Superseding
        // this registration closes the channel on either side of the SQL read.
        let (deliver, receive) = oneshot::channel();
        let (tag, retired) = self.shared.lock().replace(Selection::Loading(receive));
        let cancel = DropGuard::new(tag, |tag| {
            self.shared
                .install(|binding| (binding.generation == tag).then_some(Selection::Idle));
        });
        self.shared.changed.notify(usize::MAX);
        drop(retired);
        if self.shared.lock().generation != tag {
            return false;
        }
        let field = Arc::downgrade(&self.shared);
        let workers = db.workers.clone();
        let result = db
            .workers
            .reader_job(move |conn, registry| {
                // Authorise the start on the worker, not when the caller queues it.
                // Checking the channel alone is insufficient: an old receiver can
                // still be awaiting destruction during a replacement wake.
                if field
                    .upgrade()
                    .is_none_or(|field| field.lock().generation != tag)
                {
                    return Ok(());
                }
                let lease = Observation::register(conn, registry, request, equal, workers)?;
                let _ = deliver.send(lease);
                Ok(())
            })
            .await;
        let tag = DropGuard::dismiss(cancel);
        self.shared.install(|binding| {
            let Selection::Loading(receive) = &mut binding.selection else {
                return None;
            };
            if binding.generation != tag {
                return None;
            }
            Some(match result {
                Ok(()) => {
                    let lease = receive
                        .try_recv()
                        .expect("registered lease sender completed")
                        .expect("registration delivered its lease before acknowledgement");
                    Selection::Active(lease)
                }
                Err(error) => Selection::Rejected(error),
            })
        })
    }
}

impl<T> Drop for LiveField<T> {
    fn drop(&mut self) {
        self.shared.install(|_| Some(Selection::Dropped));
    }
}

impl<T> FieldReader<T> {
    /// Reads the current selection and its answer without advancing this reader.
    #[must_use]
    pub fn snapshot(&self) -> FieldState<T> {
        self.shared.lock().snapshot()
    }

    /// Returns the last successful answer, or the explicit initial value when absent.
    #[must_use]
    pub fn value(&self) -> Option<Arc<T>> {
        self.snapshot()
            .last_good()
            .cloned()
            .or_else(|| self.shared.initial.clone())
    }

    /// Awaits a new binding or an unread publication from the selected query.
    ///
    /// Closing the database leaves its terminal state visible; the field may
    /// still bind another database. Dropping the field yields idle, then `None`.
    pub async fn next(&mut self) -> Option<FieldState<T>> {
        let mut sampled = self.shared.lock().take(&mut self.seen);
        loop {
            match sampled {
                Poll::Ready(state) => return state,
                Poll::Pending => sampled = self.wait_for_change().await,
            }
        }
    }

    /// Arms the two listeners after an empty sample, then rechecks before waiting.
    async fn wait_for_change(&mut self) -> Poll<Option<FieldState<T>>> {
        let mut rebound = self.shared.changed.listen();
        let (mut published, sampled) = {
            let binding = self.shared.lock();
            let published = match &binding.selection {
                Selection::Active(lease) => Some(lease.cursor.changed().listen()),
                _ => None,
            };
            // Both listeners are armed. Inspect this same binding again so
            // neither the first result nor a concurrent replacement is lost.
            (published, binding.take(&mut self.seen))
        };
        if sampled.is_ready() {
            return sampled;
        }
        poll_fn(|cx| {
            if Pin::new(&mut rebound).poll(cx).is_ready()
                || published
                    .as_mut()
                    .is_some_and(|event| Pin::new(event).poll(cx).is_ready())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        // Retire the previous binding's listeners before sampling the next revision.
        drop(published);
        drop(rebound);
        self.shared.lock().take(&mut self.seen)
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Waker};

    use diesel::{dsl::sql, prelude::*, sql_types::Integer};
    use futures_executor::block_on;

    use super::*;
    use crate::QueryFamily;

    #[test]
    fn a_binding_installed_after_the_empty_sample_needs_no_later_notification() {
        let db = block_on(Database::temporary().open()).unwrap();
        let field = LiveField::new();
        let mut reader = field.reader();
        assert!(matches!(block_on(reader.next()), Some(FieldState::Idle)));
        assert!(reader.shared.lock().take(&mut reader.seen).is_pending());

        // Replace after the fast sample, before the slow path can arm either listener.
        let value = QueryFamily::<(), i32>::new(|(), conn| {
            Ok(diesel::select(sql::<Integer>("31")).get_result(conn)?)
        });
        assert!(block_on(field.replace(&db, value.bind(()))));
        let immediate =
            pin!(reader.wait_for_change()).poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(immediate,
            Poll::Ready(Poll::Ready(Some(FieldState::Observed(QueryState::Ready(value))))) if *value == 31));
        block_on(db.close()).unwrap();
    }
}
