//! Fences admission and joins the backend and every producer attached to one session.

use std::any::Any;
use std::backtrace::BacktraceStatus;
use std::error::Error;
use std::fmt;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};

use super::{DocumentKeyError, KeyErrorKind, OwnedFuture, Registration};
use crate::BackendSession;
use crate::document::{Cause, capture};

/// Retains one original physical-join failure without formatting its payload.
///
/// Display includes the join failure's capture site when backtrace capture is enabled.
#[derive(Clone)]
pub struct SessionFailure {
    /// Original join failure and capture site shared across close waiters.
    source: Arc<dyn Cause>,
}

impl SessionFailure {
    /// Retains one physical-join failure without evaluating its formatting methods.
    pub(super) fn new(error: impl Error + Send + Sync + 'static) -> Self {
        Self {
            source: capture(error),
        }
    }

    /// Returns the original typed join failure for explicit inspection.
    #[must_use]
    pub fn error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self.source.error()
    }
}

impl fmt::Debug for SessionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionFailure").finish_non_exhaustive()
    }
}

impl fmt::Display for SessionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("physical session join failed")?;
        let backtrace = self.source.backtrace();
        if backtrace.status() == BacktraceStatus::Captured {
            write!(f, "\n{backtrace}")?;
        }
        Ok(())
    }
}

impl Error for SessionFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.error())
    }
}

/// Retains all failed joins after every admitted join has finished.
#[derive(Clone, Debug)]
pub struct SessionCloseError {
    /// Failures from the backend and producers after every join has completed.
    pub(super) failures: Vec<SessionFailure>,
}

impl SessionCloseError {
    /// Returns every original failure; no failed join is treated as success.
    #[must_use]
    pub fn failures(&self) -> &[SessionFailure] {
        &self.failures
    }
}

impl fmt::Display for SessionCloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("document session did not close successfully")?;
        for failure in &self.failures {
            write!(f, "\n{failure}")?;
        }
        Ok(())
    }
}

impl Error for SessionCloseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.failures.first().map(|failure| failure as _)
    }
}

/// Retains one actual physical join until it produces an outcome.
pub(super) enum Debt {
    /// Pending work, replaced and dropped outside the session lock when ready.
    Pending(
        /// The actual backend or producer join, never a cancellation acknowledgement.
        OwnedFuture<Result<(), SessionFailure>>,
    ),
    /// Completed result retained while any other join remains pending.
    Completed(
        /// Original join outcome, shared with the cached result after every join completes.
        Result<(), SessionFailure>,
    ),
}

/// Serialises admission, shared polling and the cached terminal close result.
pub(super) struct SessionControl {
    /// Actual joins, temporarily moved to the one active close poller.
    pub(super) debts: Vec<Debt>,
    /// Providers cancelled before their physical joins are polled.
    cancellations: Vec<Weak<Registration>>,
    /// Start callbacks whose join futures are not yet attached.
    admitting: usize,
    /// Prevents concurrent close waiters from polling the same join future.
    polling: bool,
    /// Preserves readiness that another waiter can consume before this poll finishes.
    woke_while_polling: bool,
    /// Distinct close-task notifications, invoked only after releasing this lock.
    waiters: Vec<Waker>,
    /// Permanent result published only after admissions and every physical join finish.
    outcome: Option<Result<(), SessionCloseError>>,
}

/// Keeps resource ownership and admission fences outside reducer state.
pub(super) struct SessionInner {
    /// Serialises the closing fence with shared publication and accepted reloads.
    pub(super) commit: Mutex<()>,
    /// Strong resource binding used by weak document states and effect completions.
    _binding: Option<Arc<dyn Any + Send + Sync>>,
    /// Once false, no key, producer or reload can acquire new commit authority.
    pub(super) open: AtomicBool,
    /// Counts successful saves so older producer snapshots trigger fresh reads.
    pub(super) saved_epoch: AtomicU64,
    /// Owns pending joins, admission reservations and close notifications.
    pub(super) control: Mutex<SessionControl>,
}

impl SessionInner {
    /// Closes commit admission without running callbacks or joining physical work.
    pub(super) fn fence(&self) {
        let _commit = self
            .commit
            .lock()
            .expect("document session commit poisoned");
        self.open.store(false, Ordering::Release);
    }
}

/// Forwards backend readiness to all close waiters without retaining the session.
struct SessionWake(
    /// Weak owner makes a backend-retained waker inert after session destruction.
    Weak<SessionInner>,
);
impl Wake for SessionWake {
    fn wake(self: Arc<Self>) {
        if let Some(session) = self.0.upgrade() {
            let waiters = {
                let mut control = session.control.lock().expect("document session poisoned");
                control.woke_while_polling |= control.polling;
                std::mem::take(&mut control.waiters)
            };
            for waiter in waiters {
                waiter.wake();
            }
        }
    }
}

/// Reserves a physical join while a producer's start callback runs outside locks.
pub(super) struct Admission {
    /// Session that cannot finish closing until this reservation is released.
    session: Arc<SessionInner>,
}

impl Admission {
    /// Transfers the actual join, then cancels its provider if close raced the callback.
    pub(super) fn attach(
        self,
        registration: &Arc<Registration>,
        future: OwnedFuture<Result<(), SessionFailure>>,
    ) {
        let closed = {
            let mut control = self
                .session
                .control
                .lock()
                .expect("document session poisoned");
            control.debts.push(Debt::Pending(future));
            control.cancellations.push(Arc::downgrade(registration));
            !self.session.open.load(Ordering::Acquire)
        };
        if closed {
            registration.cancel();
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        let waiters = {
            let mut control = self
                .session
                .control
                .lock()
                .expect("document session poisoned");
            control.admitting -= 1;
            control.woke_while_polling |= control.polling;
            std::mem::take(&mut control.waiters)
        };
        for waiter in waiters {
            waiter.wake();
        }
    }
}

/// Owns exact backend and producer join obligations outside feature State.
///
/// Retain this handle before moving the reducer into a Store. It never owns a
/// Store, scoped route or shared value. Closing permanently fences attachment
/// admission, requests cancellations, and polls every actual join outside locks.
/// Dropping a close waiter leaves pending join futures in this owner. Dropping
/// the owner itself never manufactures successful completion.
#[derive(Clone)]
pub struct SharedDocumentSession {
    /// Shared admission state and physical work, never a store or document value.
    pub(super) inner: Arc<SessionInner>,
}

impl SharedDocumentSession {
    /// Reserves one producer start while admission remains open.
    pub(super) fn admit(&self) -> Result<Admission, DocumentKeyError> {
        let mut control = self
            .inner
            .control
            .lock()
            .expect("document session poisoned");
        if !self.inner.open.load(Ordering::Acquire) {
            return Err(DocumentKeyError::new(KeyErrorKind::Closed));
        }
        control.admitting = control
            .admitting
            .checked_add(1)
            .expect("document admissions exhausted");
        Ok(Admission {
            session: Arc::clone(&self.inner),
        })
    }

    /// Retains the backend's actual close future before any producer can be admitted.
    pub(super) fn new<Storage: BackendSession>(
        backend: Arc<Storage>,
        binding: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Self {
        let close = Box::pin(async move { backend.close().await.map_err(SessionFailure::new) });
        Self {
            inner: Arc::new(SessionInner {
                commit: Mutex::new(()),
                _binding: binding,
                open: AtomicBool::new(true),
                saved_epoch: AtomicU64::new(0),
                control: Mutex::new(SessionControl {
                    debts: vec![Debt::Pending(close)],
                    cancellations: Vec::new(),
                    admitting: 0,
                    polling: false,
                    woke_while_polling: false,
                    waiters: Vec::new(),
                    outcome: None,
                }),
            }),
        }
    }

    /// Permanently closes admission and waits for all actual admitted producer/backend work.
    ///
    /// Stop the attached document owner first. This is quiescence, not a flush:
    /// a cancelled save may still have changed storage and requires fresh reload.
    /// Multiple waiters share obligations; dropping any waiter loses no debt.
    ///
    /// # Errors
    /// Returns all original join failures after every join completes. A failed
    /// backend close does not manufacture successful quiescence.
    ///
    /// # Panics
    /// Panics if a session lock is poisoned or a cancellation callback, join poll,
    /// destructor or waiter notification panics. This session cannot be resumed
    /// after such a panic. A panic never acknowledges successful completion.
    pub async fn close(&self) -> Result<(), SessionCloseError> {
        self.inner.fence();
        let wake = Waker::from(Arc::new(SessionWake(Arc::downgrade(&self.inner))));
        poll_fn(|context| {
            let waiter = context.waker().clone();
            let (mut debts, cancellations) = {
                let mut control = self
                    .inner
                    .control
                    .lock()
                    .expect("document session poisoned");
                if let Some(outcome) = &control.outcome {
                    return Poll::Ready(outcome.clone());
                }
                if !control.waiters.iter().any(|old| old.will_wake(&waiter)) {
                    control.waiters.push(waiter);
                }
                if control.polling {
                    return Poll::Pending;
                }
                control.polling = true;
                control.woke_while_polling = false;
                (
                    std::mem::take(&mut control.debts),
                    std::mem::take(&mut control.cancellations),
                )
            };
            for cancellation in cancellations {
                if let Some(cancellation) = cancellation.upgrade() {
                    cancellation.cancel();
                }
            }
            let mut context = Context::from_waker(&wake);
            for debt in &mut debts {
                if let Debt::Pending(future) = debt
                    && let Poll::Ready(outcome) = future.as_mut().poll(&mut context)
                {
                    // Future destructors also run outside the session guard.
                    drop(std::mem::replace(debt, Debt::Completed(outcome)));
                }
            }
            let finished = debts.iter().all(|debt| matches!(debt, Debt::Completed(_)));
            let mut outcome = finished.then(|| {
                let failures: Vec<_> = debts
                    .iter()
                    .filter_map(|debt| match debt {
                        Debt::Completed(Err(failure)) => Some(failure.clone()),
                        _ => None,
                    })
                    .collect();
                if failures.is_empty() {
                    Ok(())
                } else {
                    Err(SessionCloseError { failures })
                }
            });
            let waiters = {
                let mut control = self
                    .inner
                    .control
                    .lock()
                    .expect("document session poisoned");
                // A start callback can finish while these futures are polled.
                // Preserve its newly admitted debt and never publish early join.
                if control.admitting > 0 || !control.debts.is_empty() {
                    outcome = None;
                }
                if outcome.is_none() {
                    debts.append(&mut control.debts);
                    std::mem::swap(&mut control.debts, &mut debts);
                }
                control.polling = false;
                control.outcome.clone_from(&outcome);
                let notified = std::mem::take(&mut control.woke_while_polling);
                if outcome.is_some() || notified {
                    std::mem::take(&mut control.waiters)
                } else {
                    Vec::new()
                }
            };
            // The cached outcome now owns all failures. Retired join storage
            // and any empty admission buffer are released outside the lock.
            drop(debts);
            for waiter in waiters {
                waiter.wake();
            }
            outcome.map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }
}

impl fmt::Debug for SharedDocumentSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDocumentSession")
            .finish_non_exhaustive()
    }
}
