//! Shares one owned query result across independently paced subscriptions.

use std::fmt;
use std::mem::{self, DropGuard};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;

use event_listener::Event;

use crate::{ReadError, ReadResult};

/// Compares two successful answers for a subscription that suppresses duplicates.
pub(crate) type ValueEquality<T> = fn(&T, &T) -> bool;

/// The latest outcome of an observed query.
///
/// Cloning a state shares its answer without cloning rows or retaining a database
/// subscription. Treat published answers as immutable, even if their type permits
/// mutation through a shared reference. Debug output omits their contents.
#[derive(PartialEq, Eq)]
pub enum QueryState<T> {
    /// The query succeeded, including when its answer represents an absent row.
    Ready(Arc<T>),
    /// The query or change monitor failed. The second field retains any last good answer.
    Failed(ReadError, Option<Arc<T>>),
    /// The owner closed normally (`None`) or failed, retaining any last good answer.
    Closed(Option<ReadError>, Option<Arc<T>>),
}

impl<T> QueryState<T> {
    /// Borrows the most recent successful answer, including after failure or closure.
    #[must_use]
    pub fn last_good(&self) -> Option<&Arc<T>> {
        match self {
            Self::Ready(value) => Some(value),
            Self::Failed(_, value) | Self::Closed(_, value) => value.as_ref(),
        }
    }
}

impl<T> Clone for QueryState<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Ready(value) => Self::Ready(Arc::clone(value)),
            Self::Failed(error, value) => Self::Failed(error.clone(), value.clone()),
            Self::Closed(cause, value) => Self::Closed(cause.clone(), value.clone()),
        }
    }
}

impl<T> fmt::Debug for QueryState<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ready(_) => f.write_str("Ready(..)"),
            Self::Failed(error, _) => f.debug_tuple("Failed").field(error).finish_non_exhaustive(),
            Self::Closed(cause, _) => f.debug_tuple("Closed").field(cause).finish_non_exhaustive(),
        }
    }
}

/// One request's shared state and notification for each delivery policy.
pub(crate) struct Publisher<T> {
    /// Protects the state, both revisions, and registration of the comparison function.
    inner: Mutex<Published<T>>,
    /// Wakes leases which accept even equal answers.
    latest: Event,
    /// Wakes leases whose answer or status changed.
    distinct: Event,
}

/// Values that a subscription must observe together.
struct Published<T> {
    /// The only retained outcome, regardless of how far behind a subscriber falls.
    state: QueryState<T>,
    /// Advances on every publication, except for repeated database failures.
    latest: u64,
    /// Last publication that changed the answer or status.
    distinct: u64,
    /// Only a distinct subscription supplies this function.
    equal: Option<ValueEquality<T>>,
    /// Clear the comparison function as soon as the final distinct lease drops.
    distinct_leases: usize,
}

impl<T> Published<T> {
    /// Samples a delivery policy only if the caller has not consumed this revision.
    fn snapshot_since(&self, distinct: bool, seen: Option<u64>) -> Option<(u64, QueryState<T>)> {
        let revision = if distinct { self.distinct } else { self.latest };
        (seen != Some(revision)).then(|| (revision, self.state.clone()))
    }

    /// Commits a new state and returns the retired state for disposal after unlocking.
    fn replace(&mut self, next: QueryState<T>, distinct: bool) -> QueryState<T> {
        self.latest = self
            .latest
            .checked_add(1)
            .expect("query revision exhausted");
        if distinct {
            self.distinct = self.latest;
        }
        mem::replace(&mut self.state, next)
    }

    /// Advances one lease only when its selected revision is new.
    fn take(&self, distinct: bool, seen: &mut Option<u64>) -> Poll<Option<QueryState<T>>> {
        if let Some((revision, state)) = self.snapshot_since(distinct, *seen) {
            *seen = Some(revision);
            Poll::Ready(Some(state))
        } else if matches!(self.state, QueryState::Closed(..)) {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl<T> Publisher<T> {
    /// Starts with a completed evaluation; a cache-hit subscriber does not run it again.
    pub(crate) fn new(initial: ReadResult<T>) -> Self {
        Self {
            inner: Mutex::new(Published {
                state: match initial {
                    Ok(value) => QueryState::Ready(Arc::new(value)),
                    Err(error) => QueryState::Failed(error, None),
                },
                latest: 0,
                distinct: 0,
                equal: None,
                distinct_leases: 0,
            }),
            latest: Event::new(),
            distinct: Event::new(),
        }
    }

    /// Locks only internal bookkeeping; user callbacks and destructors run after unlocking.
    fn lock(&self) -> MutexGuard<'_, Published<T>> {
        self.inner.lock().expect("query delivery lock poisoned")
    }

    /// Copies the latest answer without retaining an interest in the query.
    pub(crate) fn snapshot(&self) -> QueryState<T> {
        self.lock().state.clone()
    }

    /// Returns the wake associated with this delivery policy.
    pub(crate) fn changed(&self, distinct: bool) -> &Event {
        if distinct {
            &self.distinct
        } else {
            &self.latest
        }
    }

    /// Registers a lease at the latest state with its own initially unread position.
    pub(crate) fn subscribe(self: &Arc<Self>, equal: Option<ValueEquality<T>>) -> Cursor<T> {
        if equal.is_some() {
            let mut state = self.lock();
            state.distinct_leases += 1;
            state.equal = equal;
        }
        Cursor {
            publisher: Arc::clone(self),
            distinct: equal.is_some(),
            seen: None,
        }
    }

    /// Publishes a completed evaluation. The reader serialises evaluations for a key.
    pub(crate) fn publish(&self, result: ReadResult<T>) {
        let (previous, equal) = {
            let state = self.lock();
            (state.state.clone(), state.equal)
        };
        if matches!(previous, QueryState::Closed(..)) {
            return;
        }

        let (next, distinct) = match result {
            Ok(value) => {
                let unchanged = matches!(
                    (&previous, equal), (QueryState::Ready(old), Some(eq)) if eq(old, &value)
                );
                (QueryState::Ready(Arc::new(value)), !unchanged)
            }
            Err(error) => {
                if matches!(&previous, QueryState::Failed(old, _) if old.same_failure(&error)) {
                    return;
                }
                (
                    QueryState::Failed(error, previous.last_good().cloned()),
                    true,
                )
            }
        };
        let retired = {
            let mut state = self.lock();
            // Closing can race an application comparison. Never revive a closed key.
            if matches!(state.state, QueryState::Closed(..)) {
                return;
            }
            state.replace(next, distinct)
        };
        self.notify(distinct);
        drop(retired);
    }

    /// Publishes a terminal state once, without discarding the last successful answer.
    pub(crate) fn close(&self, cause: Option<ReadError>) {
        let retired = {
            let mut state = self.lock();
            if matches!(state.state, QueryState::Closed(..)) {
                return;
            }
            let next = QueryState::Closed(cause, state.state.last_good().cloned());
            state.replace(next, true)
        };
        self.notify(true);
        drop(retired);
    }

    /// Wakes both affected groups even if a waker in the first group unwinds.
    fn notify(&self, distinct: bool) {
        let _remaining = DropGuard::new(distinct, |changed| {
            if changed {
                self.distinct.notify(usize::MAX);
            }
        });
        self.latest.notify(usize::MAX);
    }
}

/// One lease's position. It does not retain any previously delivered answer.
pub(crate) struct Cursor<T> {
    /// Holds the shared publication, but neither a connection nor a read transaction.
    pub(crate) publisher: Arc<Publisher<T>>,
    /// Selects which revision and wake this subscriber follows.
    distinct: bool,
    /// No revision has been consumed until the first call to `next` completes.
    seen: Option<u64>,
}

impl<T> Cursor<T> {
    /// Takes a field reader's unread revision without advancing the owning observation.
    pub(crate) fn snapshot_since(&self, seen: Option<u64>) -> Option<(u64, QueryState<T>)> {
        self.publisher.lock().snapshot_since(self.distinct, seen)
    }

    /// Notifies this policy's subscribers without retaining their leases or rows.
    pub(crate) fn changed(&self) -> &Event {
        self.publisher.changed(self.distinct)
    }

    /// Copies the current state without advancing the lease or running SQL.
    pub(crate) fn snapshot(&self) -> QueryState<T> {
        self.publisher.snapshot()
    }

    /// Takes the latest unread state, or waits without storing a queue of old answers.
    pub(crate) async fn next(&mut self) -> Option<QueryState<T>> {
        if let Poll::Ready(value) = self.publisher.lock().take(self.distinct, &mut self.seen) {
            return value;
        }
        let event = self.publisher.changed(self.distinct);
        loop {
            event_listener::listener!(event => listener);
            // Check again after arming: the publication may already have happened.
            if let Poll::Ready(value) = self.publisher.lock().take(self.distinct, &mut self.seen) {
                return value;
            }
            listener.await;
        }
    }
}

impl<T> Drop for Cursor<T> {
    fn drop(&mut self) {
        if self.distinct {
            let mut state = self.publisher.lock();
            state.distinct_leases -= 1;
            if state.distinct_leases == 0 {
                state.equal = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{OnceLock, Weak};
    use std::task::{Context, Wake, Waker};

    use super::*;

    fn take<T>(cursor: &mut Cursor<T>) -> Poll<Option<QueryState<T>>> {
        pin!(cursor.next()).poll(&mut Context::from_waker(Waker::noop()))
    }

    fn ready<T>(cursor: &mut Cursor<T>) -> Arc<T> {
        match take(cursor) {
            Poll::Ready(Some(QueryState::Ready(value))) => value,
            other => panic!("expected an unread successful answer, got {other:?}"),
        }
    }

    #[test]
    fn policies_share_answers_but_not_positions_or_comparison_cost() {
        struct Answer(u8, Arc<AtomicUsize>);
        impl PartialEq for Answer {
            fn eq(&self, other: &Self) -> bool {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0 == other.0
            }
        }
        impl Eq for Answer {}

        for distinct_first in [false, true] {
            let comparisons = Arc::new(AtomicUsize::new(0));
            let answer = |value| Answer(value, Arc::clone(&comparisons));
            let publisher = Arc::new(Publisher::new(Ok(answer(1))));
            let (mut latest, mut distinct) = if distinct_first {
                let distinct = publisher.subscribe(Some(Answer::eq));
                (publisher.subscribe(None), distinct)
            } else {
                let latest = publisher.subscribe(None);
                (latest, publisher.subscribe(Some(Answer::eq)))
            };
            let mut other_distinct = publisher.subscribe(Some(Answer::eq));

            let initial = ready(&mut latest);
            assert!(Arc::ptr_eq(&initial, &ready(&mut distinct)));
            assert!(Arc::ptr_eq(&initial, &ready(&mut other_distinct)));

            publisher.publish(Ok(answer(1)));
            assert_eq!(ready(&mut latest).0, 1);
            assert!(take(&mut distinct).is_pending());
            drop(distinct);

            publisher.publish(Ok(answer(2)));
            assert!(Arc::ptr_eq(
                &ready(&mut other_distinct),
                &ready(&mut latest)
            ));
            assert_eq!(comparisons.load(Ordering::Relaxed), 2);
            drop(other_distinct);

            publisher.publish(Ok(answer(2)));
            assert_eq!(ready(&mut latest).0, 2);
            assert_eq!(comparisons.load(Ordering::Relaxed), 2);
            let mut distinct = publisher.subscribe(Some(Answer::eq));
            drop(latest);
            assert_eq!(ready(&mut distinct).0, 2);
            publisher.publish(Ok(answer(2)));
            assert!(take(&mut distinct).is_pending());
            assert_eq!(comparisons.load(Ordering::Relaxed), 3);
        }
    }

    #[test]
    fn slow_noncomparable_lease_retains_no_queue_and_snapshot_does_not_consume() {
        struct Row(&'static str);
        let publisher = Arc::new(Publisher::new(Ok(Row("private first"))));
        let mut cursor = publisher.subscribe(None);
        let initial = cursor.snapshot();
        let old = Arc::downgrade(initial.last_good().unwrap());
        assert!(!format!("{initial:?}").contains("private first"));
        assert_eq!(initial.clone().last_good().unwrap().0, "private first");
        drop(initial);

        publisher.publish(Ok(Row("middle")));
        let middle = Arc::downgrade(cursor.snapshot().last_good().unwrap());
        publisher.publish(Ok(Row("last")));
        assert!(old.upgrade().is_none());
        assert!(middle.upgrade().is_none());
        assert_eq!(ready(&mut cursor).0, "last");
        assert!(take(&mut cursor).is_pending());
    }

    #[test]
    fn both_policies_publish_failure_recovery_and_one_terminal_state() {
        let database_error = || ReadError::from(diesel::result::Error::NotFound);
        let publisher = Arc::new(Publisher::<i64>::new(Err(database_error())));
        let mut leases = [
            publisher.subscribe(None),
            publisher.subscribe(Some(i64::eq)),
        ];
        for lease in &mut leases {
            assert!(matches!(
                take(lease),
                Poll::Ready(Some(QueryState::Failed(_, None)))
            ));
        }
        publisher.publish(Err(database_error()));
        assert!(leases.iter_mut().all(|lease| take(lease).is_pending()));

        publisher.publish(Ok(7));
        let original = ready(&mut leases[0]);
        assert!(Arc::ptr_eq(&original, &ready(&mut leases[1])));
        for message in ["first rejection", "second rejection"] {
            let error = ReadError::application(std::io::Error::other(message));
            publisher.publish(Err(error));
            for lease in &mut leases {
                let Poll::Ready(Some(QueryState::Failed(error, Some(stale)))) = take(lease) else {
                    panic!("expected an application failure with a stale answer");
                };
                assert!(Arc::ptr_eq(&stale, &original));
                assert_eq!(error.source().unwrap().to_string(), message);
            }
        }
        let mut late = publisher.subscribe(Some(i64::eq));
        assert!(matches!(
            take(&mut late),
            Poll::Ready(Some(QueryState::Failed(_, Some(_))))
        ));
        publisher.publish(Ok(7));
        assert_eq!(*ready(&mut late), 7);
        for lease in &mut leases {
            assert_eq!(*ready(lease), 7);
        }
        publisher.close(Some(database_error()));
        publisher.close(None);
        publisher.publish(Ok(9));
        for lease in &mut leases {
            assert!(matches!(
                take(lease), Poll::Ready(Some(QueryState::Closed(Some(_), Some(last)))) if *last == 7
            ));
            assert!(matches!(take(lease), Poll::Ready(None)));
            assert!(matches!(
                lease.snapshot(),
                QueryState::Closed(Some(_), Some(_))
            ));
        }
    }

    #[test]
    fn comparison_may_reenter_and_a_racing_close_wins() {
        struct Probe {
            value: u8,
            owner: Arc<OnceLock<Weak<Publisher<Self>>>>,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                if let Some(owner) = self.owner.get().and_then(Weak::upgrade) {
                    assert!(
                        owner.inner.try_lock().is_ok(),
                        "dropped a row under the delivery lock"
                    );
                }
            }
        }
        let owner = Arc::new(OnceLock::new());
        let probe = |value| Probe {
            value,
            owner: Arc::clone(&owner),
        };
        let publisher = Arc::new(Publisher::new(Ok(probe(1))));
        owner
            .set(Arc::downgrade(&publisher))
            .expect("set the owner only once");
        let mut distinct = publisher.subscribe(Some(|old, new| {
            let owner = old.owner.get().unwrap().upgrade().unwrap();
            assert!(
                owner.inner.try_lock().is_ok(),
                "compared rows under the delivery lock"
            );
            owner.close(None);
            old.value == new.value
        }));
        publisher.publish(Ok(probe(2)));
        assert!(matches!(
            take(&mut distinct), Poll::Ready(Some(QueryState::Closed(None, Some(last)))) if last.value == 1
        ));
        assert!(matches!(take(&mut distinct), Poll::Ready(None)));
    }

    #[test]
    fn wakes_run_after_publication_and_outside_the_lock() {
        struct CheckWake(Arc<Publisher<u8>>, AtomicUsize);
        impl Wake for CheckWake {
            fn wake(self: Arc<Self>) {
                assert!(
                    matches!(self.0.inner.try_lock().unwrap().state, QueryState::Ready(ref row) if **row == 2)
                );
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        let publisher = Arc::new(Publisher::new(Ok(1)));
        let mut cursor = publisher.subscribe(None);
        assert_eq!(*ready(&mut cursor), 1);
        let check = Arc::new(CheckWake(Arc::clone(&publisher), AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&check));
        let mut context = Context::from_waker(&waker);
        let mut next = pin!(cursor.next());
        assert!(next.as_mut().poll(&mut context).is_pending());

        publisher.publish(Ok(2));
        assert_eq!(check.1.load(Ordering::Relaxed), 1);
        assert!(
            matches!(next.as_mut().poll(&mut context), Poll::Ready(Some(QueryState::Ready(row))) if *row == 2)
        );
    }
}
