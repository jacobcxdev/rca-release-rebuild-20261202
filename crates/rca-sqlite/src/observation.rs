//! Registers live queries and gives each subscriber its own position.

use std::fmt;
use std::hash::Hash;
use std::sync::Arc;
#[cfg(feature = "rca")]
use std::sync::Weak;

use diesel::SqliteConnection;

use crate::delivery::{Cursor, ValueEquality};
use crate::registry::{Interest, Registry};
use crate::workers::Workers;
use crate::{Database, Error, ErrorKind, QueryState, Request};

#[cfg(test)]
mod tests;

/// Subscribes to a query without retaining a queue of unread answers.
///
/// Each subscriber owns a separate position. Dropping one subscription leaves
/// the others intact. A saved snapshot keeps its answer, not the subscription.
pub struct Observation<T> {
    /// Retires the delivery policy before dropping the final interest in the query.
    pub(crate) cursor: Cursor<T>,
    /// Keeps the database and this exact request generation alive.
    interest: Arc<Interest>,
}

impl<T> fmt::Debug for Observation<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observation").finish_non_exhaustive()
    }
}

impl<T> Observation<T> {
    /// Takes the initial lease on the reader after the caller authorises registration.
    pub(crate) fn register<R: Request<Output = T> + Eq + Hash>(
        conn: &mut SqliteConnection,
        registry: &mut Registry,
        request: R,
        equal: Option<ValueEquality<T>>,
        workers: Workers,
    ) -> Result<Self, Error> {
        let (cursor, interest) = registry.register(conn, request, equal, workers)?;
        Ok(Self { cursor, interest })
    }

    /// Reads the latest result without running SQL or advancing the subscription.
    #[must_use]
    pub fn snapshot(&self) -> QueryState<T> {
        self.cursor.snapshot()
    }

    /// Returns the current state first, then the latest unread state.
    ///
    /// A slow reader can skip intermediate results. After one terminal state,
    /// all subsequent calls return `None`.
    pub async fn next(&mut self) -> Option<QueryState<T>> {
        self.cursor.next().await
    }

    /// Requests a fresh evaluation and returns the latest state, even for equal rows.
    ///
    /// If shutdown prevents the refresh, this returns the owner's final state.
    /// If the owner rejects a call from its own database callback, only this
    /// caller sees that failure. Other subscribers keep their current state.
    pub async fn refresh(&self) -> QueryState<T> {
        self.evaluation().await
    }

    /// Targets the exact registered entry without extending its subscription lifetime.
    pub(crate) fn evaluation(&self) -> impl Future<Output = QueryState<T>> + use<T> {
        let id = self.interest.id;
        let workers = self.interest.workers.clone();
        let publisher = Arc::clone(&self.cursor.publisher);
        async move {
            let state = publisher.snapshot();
            if matches!(state, QueryState::Closed(..)) {
                return state;
            }
            match workers
                .reader_job(move |conn, registry| registry.refresh(conn, id))
                .await
            {
                Ok(()) => publisher.snapshot(),
                Err(error) if matches!(error.kind(), ErrorKind::Closed | ErrorKind::WorkerLost) => {
                    // Admission can close before the reader has published its terminal state.
                    let _ = workers.close().await;
                    publisher.snapshot()
                }
                Err(error) => QueryState::Failed(error, state.last_good().cloned()),
            }
        }
    }

    /// Lets a feature request a refresh without putting a lease in its state.
    #[cfg(feature = "rca")]
    pub(crate) fn refresh_handle(&self) -> RefreshHandle {
        RefreshHandle(Arc::downgrade(&self.interest))
    }
}

/// Identifies a feature's request without retaining the database or any result.
#[cfg(feature = "rca")]
#[derive(Clone)]
pub(crate) struct RefreshHandle(Weak<Interest>);

#[cfg(feature = "rca")]
impl RefreshHandle {
    /// Refreshes only this generation. A retired observation needs no work.
    pub(crate) async fn refresh(&self) {
        if let Some(interest) = self.0.upgrade() {
            let id = interest.id;
            let workers = interest.workers.clone();
            drop(interest);
            let _ = workers
                .reader_job(move |conn, registry| registry.refresh(conn, id))
                .await;
        }
    }
}

impl Database {
    /// Observes changes to the value of a request, including failure and recovery.
    ///
    /// Equal requests on this owner share SQL evaluation. Equal successful
    /// answers do not advance this subscription.
    ///
    /// # Errors
    /// Returns an error if the owner cannot register the request. If the query
    /// itself fails, the observation reports [`QueryState::Failed`] instead.
    pub async fn observe<R>(&self, request: R) -> Result<Observation<R::Output>, Error>
    where
        R: Request + Eq + Hash,
        R::Output: Eq,
    {
        self.subscribe(request, Some(R::Output::eq)).await
    }

    /// Observes successful evaluations even when they produce the same answer.
    ///
    /// The result type needs no equality check. As with [`Self::observe`], a
    /// slow subscriber can skip intermediate states. Both methods suppress
    /// consecutive equal database failures but publish each application rejection.
    ///
    /// # Errors
    /// Returns an error if the owner cannot register the request.
    pub async fn observe_latest<R>(&self, request: R) -> Result<Observation<R::Output>, Error>
    where
        R: Request + Eq + Hash,
    {
        self.subscribe(request, None).await
    }

    /// Transfers the initial lease directly to the subscribing caller.
    async fn subscribe<R: Request + Eq + Hash>(
        &self,
        request: R,
        equal: Option<ValueEquality<R::Output>>,
    ) -> Result<Observation<R::Output>, Error> {
        let workers = self.workers.clone();
        self.workers
            .reader_job(move |conn, registry| {
                Observation::register(conn, registry, request, equal, workers)
            })
            .await
    }
}
