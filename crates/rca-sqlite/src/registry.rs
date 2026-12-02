//! Shares query evaluations on the reader thread and schedules work after commits.

use std::any::{Any, TypeId};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, Hash, RandomState};
use std::ops::Bound::{Excluded, Included};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, TryRecvError};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use diesel::SqliteConnection;

use crate::changes::Changes;
use crate::delivery::{Cursor, Publisher, ValueEquality};
use crate::query::{PassMemo, QueryReader, ScopeToken};
use crate::workers::Workers;
use crate::{Error, Operation, ReadResult, Request, connection, transaction};

mod evaluation;
#[cfg(test)]
mod tests;

use evaluation::{ReadSet, evaluate};

/// Samples external changes only while queries have subscribers.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Starts contention retries promptly without spinning on a locked file.
const FIRST_RETRY: Duration = Duration::from_millis(10);
/// Limits both contention and change-monitor backoff after repeated failures.
const MAX_RETRY: Duration = Duration::from_secs(1);
/// Stop waiting for precision; an ordinary refresh then handles the commit.
const PROBE_DEADLINE: Duration = Duration::from_millis(10);
/// Limits the number of silent keys that share one snapshot before the reader yields.
const SILENT_LIMIT: usize = 32;

/// Hashing narrows the search; the registry still checks the full request for equality.
type Bucket = (TypeId, u64);
/// Only the last lease for an entry queues its ID for removal.
type Retired = Arc<Mutex<Vec<u64>>>;

/// Keeps the database alive and identifies one registration generation.
pub(crate) struct Interest {
    /// A fresh generation prevents a late release from removing a replacement.
    pub(crate) id: u64,
    /// Owns the file and wakes its reader without taking a command slot.
    pub(crate) workers: Workers,
    /// Allows the reader to retire just the affected entry.
    retired: Weak<Mutex<Vec<u64>>>,
}

impl Drop for Interest {
    fn drop(&mut self) {
        if let Some(retired) = self.retired.upgrade() {
            retired
                .lock()
                .expect("retired query lock poisoned")
                .push(self.id);
            self.workers.wake_reader();
        }
    }
}

/// Tells the refresh pass whether the query ran and whether it needs a retry.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Evaluation {
    /// The pinned snapshot proved that the previous answer still applies.
    Skipped,
    /// The reader passed a value or a non-retryable error to the publisher.
    Published,
    /// The reader passed a retryable error to the publisher, even if it repeats the last error.
    Retry,
}

/// Operations the reader can perform without knowing a query's result type.
trait Live: Any {
    /// Tests whether this entry can use a shared snapshot without running a query.
    fn silent_for(&self, table: &str, id: i64) -> bool;
    /// Runs the query, passes its result to the publisher, and reports whether to retry.
    fn run(&self, conn: &mut SqliteConnection) -> ReadResult<bool>;
    /// Runs the query unless the pinned snapshot proves its previous answer still applies.
    fn run_tracked(
        &self,
        conn: &mut SqliteConnection,
        policy: &crate::ReaderPolicyReceipt,
        changes: &Changes,
        epoch: &Cell<Option<u32>>,
        memo: &PassMemo,
    ) -> ReadResult<Evaluation>;
    /// Marks monitoring as failed without discarding the last good result.
    fn monitor_failed(&self, error: &Error);
    /// Wakes every remaining lease with a terminal state.
    fn close(&self, cause: Option<Error>);
}

/// Owns the request and the only publisher of its result.
struct Typed<R: Request> {
    /// Holds the complete query key, including its bound values.
    request: R,
    /// Shares each owned result across all leases for this key.
    publisher: Arc<Publisher<R::Output>>,
    /// Only a successful fetch can establish which later changes may be skipped.
    reads: RefCell<ReadSet>,
    /// Once an `observe_latest` lease joins, this entry no longer skips queries.
    always_evaluate: Cell<bool>,
}

impl<R: Request> Live for Typed<R> {
    fn silent_for(&self, table: &str, id: i64) -> bool {
        !self.always_evaluate.get()
            && match &*self.reads.borrow() {
                ReadSet::Opaque => false,
                ReadSet::Row => crate::projection::known_row(&self.request)
                    .is_some_and(|key| key.main_projection() && key.disjoint(table, id)),
                ReadSet::Tables(region) => !region.contains_table(table),
            }
    }

    fn run(&self, conn: &mut SqliteConnection) -> ReadResult<bool> {
        let result = transaction::observe(conn, |conn| self.request.fetch(conn))?;
        let retry = result.as_ref().is_err_and(Error::is_retryable);
        self.publisher.publish(result);
        Ok(retry)
    }

    fn run_tracked(
        &self,
        conn: &mut SqliteConnection,
        policy: &crate::ReaderPolicyReceipt,
        changes: &Changes,
        epoch: &Cell<Option<u32>>,
        memo: &PassMemo,
    ) -> ReadResult<Evaluation> {
        let latest = self.always_evaluate.get();
        let policy =
            (!latest || self.request.scoped_fetch(ScopeToken::NEW).is_some()).then_some(policy);
        let result = evaluate(
            &self.request,
            conn,
            policy,
            if latest { &Changes::All } else { changes },
            &self.reads.borrow(),
            epoch,
            memo,
        )?;
        Ok(match result {
            Ok(None) => Evaluation::Skipped,
            Ok(Some((value, shape))) => {
                self.reads.replace(shape);
                self.publisher.publish(Ok(value));
                Evaluation::Published
            }
            Err(error) => {
                let retry = error.is_retryable();
                epoch.set(None);
                self.reads.replace(ReadSet::Opaque);
                self.publisher.publish(Err(error));
                if retry {
                    Evaluation::Retry
                } else {
                    Evaluation::Published
                }
            }
        })
    }

    fn monitor_failed(&self, error: &Error) {
        self.reads.replace(ReadSet::Opaque);
        self.publisher.publish(Err(error.clone()));
    }

    fn close(&self, cause: Option<Error>) {
        self.publisher.close(cause);
    }
}

/// Holds only a weak lease so this registry cannot keep its own database alive.
struct Entry {
    /// Locates this generation in the hash index when it retires.
    bucket: Bucket,
    /// Can be upgraded only while at least one subscriber still owns the request.
    interest: Weak<Interest>,
    /// Evaluates the request and publishes its typed answer.
    live: Box<dyn Live>,
    /// Matches the entry in the ordered retry queue, if present.
    retry_at: Option<Instant>,
    /// Delay to use after the next retryable failure.
    delay: Duration,
}

impl Entry {
    /// Keeps one deadline per query and resets its backoff when the query recovers.
    fn update_retry(&mut self, retries: &mut BTreeSet<(Instant, u64)>, id: u64, retry: bool) {
        if let Some(previous) = self.retry_at.take() {
            retries.remove(&(previous, id));
            if !retry {
                self.delay = FIRST_RETRY;
            }
        }
        if retry {
            let next = Instant::now() + self.delay;
            retries.insert((next, id));
            self.retry_at = Some(next);
            self.delay = (self.delay * 2).min(MAX_RETRY);
        }
    }
}

/// A writer sample requested after reading the reader's version for this commit.
struct PendingProbe {
    /// Receives the original writer's data version, if available.
    reply: Receiver<Option<i64>>,
    /// The managed update that still needs writer confirmation.
    changes: Changes,
    /// Sampled after the monitor opened its snapshot, before asking the writer.
    epoch: u32,
    /// After this time, the reader refreshes every request without waiting for a reply.
    deadline: Instant,
}

/// Tracks external commits on the same persistent connection, outside read transactions.
#[derive(Default)]
struct Monitor {
    /// Sampled solely on the original writer, never compared with the reader's counter.
    writer_version: Option<i64>,
    /// Holds one candidate update until the writer replies or the deadline expires.
    pending: Option<PendingProbe>,
    /// Last change counter read from this connection.
    version: Option<i64>,
    /// Failure reported to subscribers until monitoring resumes.
    error: Option<Error>,
    /// Next poll, or the next attempt to restore monitoring.
    next: Option<Instant>,
    /// Backoff after a failed read of the change counter.
    delay: Option<Duration>,
}

/// Serialises request registration, publication, and retirement on one reader.
#[derive(Default)]
pub(crate) struct Registry {
    /// Identifies the reader authoriser that can confirm a snapshot for selective refresh.
    policy: Option<crate::ReaderPolicyReceipt>,
    /// Narrows request lookup to a concrete type and its hash.
    buckets: HashMap<Bucket, Vec<u64>>,
    /// Orders live requests by generation so each refresh pass can make progress.
    entries: BTreeMap<u64, Entry>,
    /// Keys hashes for this database only.
    hasher: RandomState,
    /// Last generation assigned. Removing a request never reuses its ID.
    last_id: u64,
    /// Holds the IDs of requests whose final subscriber has dropped.
    retired: Retired,
    /// Orders contention retries by deadline, independently of ordinary refreshes.
    retries: BTreeSet<(Instant, u64)>,
    /// Detects commits outside this owner as well as failures of that check.
    monitor: Monitor,
    /// Records a commit from this owner that the reader has not yet processed.
    managed_commit: Changes,
    /// The last visited ID and last eligible ID for a finite refresh pass.
    pass: Option<(u64, u64, Changes)>,
    /// Only the current pass may use this cut; it is never merged with another pass.
    epoch: Cell<Option<u32>>,
    /// Reuses only the last statement's inputs within one confirmed reader pass.
    memo: PassMemo,
    /// Schedules a complete pass for a change seen during the current one.
    another_pass: Changes,
}

impl Registry {
    /// Starts an empty registry with the receipt from reader setup, if any.
    pub(crate) fn with_policy(policy: Option<crate::ReaderPolicyReceipt>) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }

    /// Revokes the receipt and discards any pending proof for selective refresh.
    pub(crate) fn release_policy(&mut self) {
        if let Some(policy) = self.policy.take() {
            policy.revoke();
        }
        self.interrupt_cut();
    }

    /// Revokes reader custody before an application request can use the connection.
    pub(crate) fn release_if_opaque<R: Request>(&mut self, request: &R) {
        if self.policy.is_some()
            && crate::projection::known_row(request).is_none()
            && request.scoped_fetch(ScopeToken::NEW).is_none()
        {
            self.release_policy();
        }
    }

    /// Runs a fresh request under the same connection rules as a subscription.
    pub(crate) fn read_request<R: Request>(
        &mut self,
        conn: &mut SqliteConnection,
        request: &R,
    ) -> transaction::Attempt<R::Output> {
        if let Some(policy) = &self.policy
            && let Some(fetch) = request.scoped_fetch(ScopeToken::NEW)
        {
            return transaction::observe(conn, |conn| {
                fetch(request, &mut QueryReader::new(conn, Some(policy)))
            });
        }
        self.release_if_opaque(request);
        transaction::read(conn, |conn| request.fetch(conn))
    }

    /// A caller job, retry, or second monitor sample may touch the pager
    /// outside the sealed evaluation sequence. It cannot extend the old cut.
    pub(crate) fn interrupt_cut(&mut self) {
        // No fetch is in progress on this reader. An inactive receipt cannot
        // yield another precise result, even for an already registered key.
        if self.policy.as_ref().is_some_and(|policy| !policy.active()) {
            self.policy = None;
        }
        if self.epoch.get().is_none() && self.monitor.pending.is_none() {
            return;
        }
        self.memo.clear();
        self.epoch.set(None);
        if self.monitor.pending.take().is_some() {
            self.dirty(Changes::All);
        }
    }
    /// Joins an existing request or arms monitoring before the first snapshot.
    pub(crate) fn register<R: Request + Eq + Hash>(
        &mut self,
        conn: &mut SqliteConnection,
        request: R,
        equal: Option<ValueEquality<R::Output>>,
        workers: Workers,
    ) -> ReadResult<(Cursor<R::Output>, Arc<Interest>)> {
        self.reap();
        self.release_if_opaque(&request);
        let bucket = (TypeId::of::<R>(), self.hasher.hash_one(&request));
        if let Some(ids) = self.buckets.get(&bucket) {
            for id in ids {
                let entry = &self.entries[id];
                let any: &dyn Any = entry.live.as_ref();
                let typed = any
                    .downcast_ref::<Typed<R>>()
                    .expect("bucket type must match request");
                if typed.request == request
                    && let Some(interest) = entry.interest.upgrade()
                {
                    if equal.is_none() {
                        typed.always_evaluate.set(true);
                    }
                    return Ok((typed.publisher.subscribe(equal), interest));
                }
            }
        }

        if self.entries.is_empty() {
            if self.policy.is_some() {
                self.monitor.writer_version = workers.initial_writer_version();
            }
            self.sample(conn);
        }
        let mut shape = ReadSet::Opaque;
        let result = match &self.monitor.error {
            Some(error) => Err(error.clone()),
            None => evaluate(
                &request,
                conn,
                self.policy
                    .as_ref()
                    .filter(|_| equal.is_some() || request.scoped_fetch(ScopeToken::NEW).is_some()),
                &Changes::All,
                &ReadSet::Opaque,
                &Cell::new(None),
                &self.memo,
            )?
            .map(|answer| {
                let (value, valid) = answer.expect("initial reads cannot be skipped");
                shape = valid;
                value
            }),
        };
        let retry = self.monitor.error.is_none() && result.as_ref().is_err_and(Error::is_retryable);
        let publisher = Arc::new(Publisher::new(result));
        let cursor = publisher.subscribe(equal);
        self.last_id = self
            .last_id
            .checked_add(1)
            .expect("query identifier exhausted");
        let id = self.last_id;
        let interest = Arc::new(Interest {
            id,
            workers,
            retired: Arc::downgrade(&self.retired),
        });
        let mut entry = Entry {
            bucket,
            interest: Arc::downgrade(&interest),
            live: Box::new(Typed {
                request,
                publisher,
                reads: RefCell::new(shape),
                always_evaluate: Cell::new(equal.is_none()),
            }),
            retry_at: None,
            delay: FIRST_RETRY,
        };
        entry.update_retry(&mut self.retries, id, retry);
        self.entries.insert(id, entry);
        self.buckets.entry(bucket).or_default().push(id);
        Ok((cursor, interest))
    }

    /// Records a managed commit. A full caller queue cannot lose this signal.
    #[cfg(test)]
    pub(crate) fn invalidate(&mut self) {
        self.invalidate_changes(Changes::All);
    }

    /// Accumulates committed changes for the next reader sample.
    pub(crate) fn invalidate_changes(&mut self, changes: Changes) {
        self.managed_commit.merge(changes);
    }

    /// Schedules a refresh without restarting the current pass on each commit.
    fn dirty(&mut self, changes: Changes) {
        if matches!(changes, Changes::None) {
            return;
        }
        if self.pass.is_some() {
            // The two cuts have different coverage. Finish the current pass
            // broadly and revisit the earlier keys without retaining either cut.
            self.epoch.set(None);
            self.another_pass = Changes::All;
        } else {
            // A registration made after this cut gets a strictly larger ID.
            self.pass = Some((0, self.last_id, changes));
        }
    }

    /// Removes only retired generations; a queued release cannot affect a replacement.
    fn reap(&mut self) {
        let ids = std::mem::take(&mut *self.retired.lock().expect("retired query lock poisoned"));
        for id in ids {
            let entry = self
                .entries
                .remove(&id)
                .expect("a final lease retires its generation once");
            if let Some(at) = entry.retry_at {
                self.retries.remove(&(at, id));
            }
            let ids = self
                .buckets
                .get_mut(&entry.bucket)
                .expect("entry must have a bucket");
            ids.retain(|&live| live != id);
            if ids.is_empty() {
                self.buckets.remove(&entry.bucket);
            }
        }
        if self.entries.is_empty() {
            self.monitor = Monitor::default();
            self.pass = None;
            self.epoch.set(None);
            self.another_pass = Changes::None;
            self.managed_commit = Changes::None;
        }
    }

    /// Returns a pager epoch only while the reader can use a writer probe.
    fn probe_epoch(&self, conn: &mut SqliteConnection) -> Option<u32> {
        self.policy.as_ref().filter(|receipt| receipt.active())?;
        connection::reader_epoch(conn)
    }

    /// Samples before reading rows so a concurrent external commit stays detectable.
    fn sample(&mut self, conn: &mut SqliteConnection) {
        let interrupted = self.monitor.pending.is_some();
        self.interrupt_cut();
        match connection::data_version(conn) {
            Ok(version) => {
                let version_differs = self
                    .monitor
                    .version
                    .replace(version)
                    .is_some_and(|old| old != version);
                let recovered = self.monitor.error.take().is_some();
                let changes = std::mem::take(&mut self.managed_commit);
                if !interrupted
                    && version_differs
                    && changes.is_pending()
                    && !recovered
                    && let Some(epoch) = self.probe_epoch(conn)
                    && let Some(reply) = self
                        .entries
                        .values()
                        .find_map(|entry| entry.interest.upgrade())
                        .and_then(|interest| interest.workers.probe_writer())
                {
                    self.monitor.pending = Some(PendingProbe {
                        reply,
                        changes,
                        epoch,
                        deadline: Instant::now() + PROBE_DEADLINE,
                    });
                } else if recovered || version_differs || changes != Changes::None {
                    self.dirty(Changes::All);
                }
                self.monitor.delay = None;
                self.monitor.next = Some(Instant::now() + POLL_INTERVAL);
            }
            Err(error) => {
                self.monitor.pending = None;
                self.monitor.writer_version = None;
                for entry in self.entries.values() {
                    entry.live.monitor_failed(&error);
                }
                self.monitor.error = Some(error);
                let delay = self.monitor.delay.unwrap_or(FIRST_RETRY);
                self.monitor.next = Some(Instant::now() + delay);
                self.monitor.delay = Some((delay * 2).min(MAX_RETRY));
            }
        }
        self.managed_commit = Changes::None;
    }

    /// A newly narrowed pass must return to the reader loop before visiting a key.
    fn poll_confirmation(&mut self, now: Instant) -> bool {
        let Some(probe) = self.monitor.pending.take() else {
            return false;
        };
        let sample = if now >= probe.deadline {
            None
        } else {
            match probe.reply.try_recv() {
                Ok(version) => version,
                Err(TryRecvError::Disconnected) => None,
                Err(TryRecvError::Empty) => {
                    self.monitor.pending = Some(probe);
                    return false;
                }
            }
        };
        let previous = std::mem::replace(&mut self.monitor.writer_version, sample);
        if self.pass.is_none()
            && let Some(version) = sample
            && previous == Some(version)
            && let Some(changes) = probe.changes.confirmed(version)
        {
            self.memo.clear();
            self.epoch.set(Some(probe.epoch));
            self.dirty(changes);
            true
        } else {
            self.dirty(Changes::All);
            false
        }
    }

    /// Completes an explicit refresh or an automatic reevaluation of a live key.
    pub(crate) fn refresh(&mut self, conn: &mut SqliteConnection, id: u64) -> ReadResult<()> {
        self.interrupt_cut();
        self.refresh_changes(conn, id, &Changes::All).map(|_| ())
    }

    /// Schedules any retry and returns true only for a proven skip.
    fn refresh_changes(
        &mut self,
        conn: &mut SqliteConnection,
        id: u64,
        changes: &Changes,
    ) -> ReadResult<bool> {
        if let Some(entry) = self.entries.get_mut(&id)
            && self.monitor.error.is_none()
        {
            let (retry, skipped) = if let Some(policy) = &self.policy {
                let outcome =
                    entry
                        .live
                        .run_tracked(conn, policy, changes, &self.epoch, &self.memo)?;
                (outcome == Evaluation::Retry, outcome == Evaluation::Skipped)
            } else {
                // An owner cannot acquire a reader policy after opening. Releasing it
                // already cleared the cut, so ordinary reads never need row-shape state.
                (entry.live.run(conn)?, false)
            };
            entry.update_retry(&mut self.retries, id, retry);
            return Ok(skipped);
        }
        Ok(false)
    }

    /// Selects the next entry and the last silent key its snapshot could cover.
    fn pass_prefix(&self, last: u64, end: u64, changes: &Changes) -> Option<(u64, u64)> {
        let mut entries = self
            .entries
            .range((Excluded(last), Included(end)))
            .peekable();
        let (&first, _) = *entries.peek()?;
        let through = if first != end
            && self.epoch.get().is_some()
            && self
                .policy
                .as_ref()
                .is_some_and(crate::ReaderPolicyReceipt::active)
        {
            entries
                .take(SILENT_LIMIT)
                // A failed read clears its row shape before scheduling a retry.
                .take_while(|(_, entry)| {
                    changes.confirmed_disjoint(|table, id| entry.live.silent_for(table, id))
                        == Some(true)
                })
                .last()
                .map_or(first, |(&key, _)| key)
        } else {
            first
        };
        Some((first, through))
    }

    /// Runs at most one retry and one pass transaction, then yields to caller jobs.
    pub(crate) fn maintain(
        &mut self,
        conn: &mut SqliteConnection,
        now: Instant,
    ) -> ReadResult<Option<Instant>> {
        self.reap();
        if self.entries.is_empty() {
            return Ok(None);
        }
        // During a monitoring failure, commits remain dirty. They must not
        // bypass the backoff and turn a busy writer into a polling loop.
        if !matches!(self.managed_commit, Changes::None) && self.monitor.error.is_none()
            || self.monitor.next.is_some_and(|at| at <= now)
        {
            self.sample(conn);
        }
        if self.monitor.error.is_some() {
            return Ok(self.monitor.next);
        }
        if self.poll_confirmation(now) {
            // The writer publishes every preceding commit notification before
            // answering its probe. Reuse the loop's ordinary notification drain
            // *after* that answer: the anchor may already include a second
            // managed write, which the writer's own data_version cannot see.
            return Ok(Some(now));
        }
        let retry = self.retries.first().copied().filter(|(at, _)| *at <= now);
        if let Some((_, id)) = retry {
            self.refresh(conn, id)?;
        }
        if let Some((last, end, changes)) = self.pass.take() {
            if let Some((first, through)) = self.pass_prefix(last, end, &changes) {
                // A skip requires the original epoch: continue_cut can only retain or clear it.
                // Any failure or publication belongs to the first entry alone.
                let visited = if retry.is_none_or(|(_, retried)| retried != first)
                    && self.refresh_changes(conn, first, &changes)?
                    && first != through
                    && self
                        .policy
                        .as_ref()
                        .is_some_and(crate::ReaderPolicyReceipt::active)
                {
                    through
                } else {
                    first
                };
                self.pass = Some((visited, end, changes));
            } else {
                self.memo.clear();
                self.epoch.set(None);
                let next = std::mem::take(&mut self.another_pass);
                self.dirty(next);
            }
        }
        Ok(if self.pass.is_some() {
            Some(now)
        } else {
            self.monitor
                .next
                .into_iter()
                .chain(self.monitor.pending.as_ref().map(|probe| probe.deadline))
                .chain(self.retries.first().map(|(at, _)| *at))
                .min()
        })
    }

    /// Publishes shutdown to every key, even when a subscriber's terminal wake unwinds.
    pub(crate) fn close(&self, cause: Option<&Error>) -> ReadResult<()> {
        let mut wake_failure = None;
        let mut payloads = Vec::new();
        for entry in self.entries.values() {
            let terminal = cause.or(wake_failure.as_ref()).cloned();
            // A key commits its terminal state before invoking its wakers. Do not
            // reopen it, and do not let its failed wake strand unrelated keys.
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| entry.live.close(terminal))) {
                wake_failure.get_or_insert_with(|| Error::worker_lost(Operation::Read));
                payloads.push(payload);
            }
        }
        // Dispose of application payloads only after waking the other keys.
        for payload in payloads {
            crate::workers::discard_payload(payload);
        }
        wake_failure.map_or(Ok(()), Err)
    }
}
