//! Bounds pending jobs and orders admission against the owner's shutdown cut.

#[cfg(test)]
mod tests;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender};
use event_listener::{Event, Listener};

use super::{Reader, discard_payload};
use crate::changes::Changes;
use crate::{Error, Operation};

/// Delivers a connection only if a job is allowed to start.
pub(super) type Job<C> = Box<dyn FnOnce(Result<&mut C, Error>, &Queues) + Send>;

/// Keeps caller backpressure separate from the worker's blocking wait.
pub(super) struct Lane<C> {
    /// Holds admitted jobs until the worker can start them.
    sender: Sender<Job<C>>,
    /// Also lets shutdown reject queued reads while a callback is blocked.
    receiver: Receiver<Job<C>>,
    /// Notifies callers when space becomes available or admission stops.
    space: Event,
    /// Identifies direct re-entry without a global or thread-local registry.
    pub(super) worker: OnceLock<ThreadId>,
}

impl<C> Lane<C> {
    /// Creates one queue with room for this many unstarted callbacks.
    fn new(capacity: usize) -> Self {
        let (sender, receiver) = async_channel::bounded(capacity);
        Self {
            sender,
            receiver,
            space: Event::new(),
            worker: OnceLock::new(),
        }
    }

    /// Receives a job on its native worker, releasing one admission slot.
    pub(super) fn receive(&self, queues: &Queues, op: Operation) -> Option<Job<C>> {
        let job = self.receiver.recv_blocking().ok()?;
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            self.space.notify_additional(1);
        })) {
            // A capacity waker unwound after dequeue, but before the job
            // started. Give it an explicit rejection rather than an unknown outcome.
            queues.stop(true);
            job(Err(Error::worker_lost(op)), queues);
            discard_payload(payload);
            return None;
        }
        Some(job)
    }

    /// Takes at most one job before the next round of observation maintenance.
    pub(super) fn try_receive(&self) -> Option<Job<C>> {
        let job = self.receiver.try_recv().ok()?;
        self.space.notify_additional(1);
        Some(job)
    }

    /// Rejects queued work without waiting for a callback already in progress.
    fn reject_pending(&self, queues: &Queues, op: Operation) {
        let mut payloads = Vec::new();
        while let Ok(job) = self.receiver.try_recv() {
            // Rejecting can still run a destructor for an application capture.
            // Do not strand the other callers if that destructor unwinds.
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                job(Err(queues.stopped_error(op)), queues);
            })) {
                queues.stop(true);
                payloads.push(payload);
            }
        }
        for payload in payloads {
            discard_payload(payload);
        }
    }
}

/// Records whether an admitted write may still start.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Both queues accept new work.
    Open,
    /// Accepted writes drain; reads must not start.
    Closing,
    /// Neither worker may start another callback.
    Lost,
}

/// Shares lifecycle state without retaining any public database handle.
pub(super) struct Queues {
    /// Orders application job admission and start against shutdown.
    phase: Mutex<Phase>,
    /// Queues fresh reads separately from transactions that might commit.
    pub(super) reader: Lane<Reader>,
    /// Drains accepted writes on normal close.
    pub(super) writer: Lane<crate::transaction::Writer>,
    /// Prevents a discarded capture's destructor from waiting on its own join.
    pub(super) closer: OnceLock<ThreadId>,
    /// Preserves an unsuccessful temporary directory removal for all close callers.
    pub(super) cleanup_error: OnceLock<Error>,
    /// Parks the reader only after checking all sources of work.
    pub(super) reader_wake: Event,
    /// Persists managed invalidation even when the reader is executing SQL.
    dirty: AtomicBool,
    /// An opening sample from the original writer permits later version probes.
    initial_version: OnceLock<i64>,
    /// Only the first committed row receipt creates an inbox for the reader to drain.
    rows: OnceLock<Mutex<Changes>>,
    /// Allows at most one writer sample between admission and reply.
    probe_pending: AtomicBool,
    /// Makes a normal terminal publication wait for the last admitted write.
    writer_done: AtomicBool,
}

impl Queues {
    /// Creates separate bounded lanes that share one admission cut.
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            phase: Mutex::new(Phase::Open),
            reader: Lane::new(capacity),
            writer: Lane::new(capacity),
            closer: OnceLock::new(),
            cleanup_error: OnceLock::new(),
            reader_wake: Event::new(),
            dirty: AtomicBool::new(false),
            initial_version: OnceLock::new(),
            rows: OnceLock::new(),
            probe_pending: AtomicBool::new(false),
            writer_done: AtomicBool::new(false),
        }
    }

    /// Stops admission on both queues without waiting for space or running queued jobs.
    pub(super) fn stop(&self, lost: bool) {
        let mut phase = self.phase.lock().expect("queue phase lock poisoned");
        if lost {
            *phase = Phase::Lost;
        } else if *phase == Phase::Open {
            *phase = Phase::Closing;
        }
        self.reader.sender.close();
        self.writer.sender.close();
        drop(phase);

        self.reader_wake.notify(1);
        let _remaining = std::mem::DropGuard::new(&self.writer.space, |space| {
            space.notify(usize::MAX);
        });
        self.reader.space.notify(usize::MAX);
    }

    /// Records the row identified by a committed statement, or refreshes all reads.
    pub(super) fn committed(&self, changes: Changes) {
        if changes.is_pending() {
            self.rows
                .get_or_init(Mutex::default)
                .lock()
                .expect("commit lock poisoned")
                .merge(changes);
            self.reader_wake.notify(1);
        } else {
            self.committed_broad();
        }
    }

    /// An ordinary write can affect any query. It need not consult row tracking.
    pub(super) fn committed_broad(&self) {
        // The reader listens before it takes the batch. If it already took
        // the previous one, this swap sees false and sends a fresh wake.
        if !self.dirty.swap(true, Ordering::Release) {
            self.reader_wake.notify(1);
        }
    }

    /// Claims the current batch without losing a commit made during its read.
    pub(super) fn take_changes(&self) -> Changes {
        let broad = self.dirty.swap(false, Ordering::AcqRel);
        let rows = self.rows.get().map_or(Changes::None, |rows| {
            std::mem::take(&mut *rows.lock().expect("commit lock poisoned"))
        });
        if broad { Changes::All } else { rows }
    }

    /// Enables reader requests for a data version from this writer.
    pub(super) fn enable_writer_probe(&self, initial_version: i64) {
        let _ = self.initial_version.set(initial_version);
    }

    /// Returns the tracked writer's opening data version, if available.
    pub(super) fn initial_writer_version(&self) -> Option<i64> {
        self.initial_version.get().copied()
    }

    /// Sends a sample request without waiting on the reader or growing a backlog.
    pub(super) fn probe_writer(&self) -> Option<std::sync::mpsc::Receiver<Option<i64>>> {
        self.initial_version.get()?;
        if self.probe_pending.swap(true, Ordering::AcqRel) {
            return None;
        }
        let (send, recv) = std::sync::mpsc::sync_channel(1);
        let job: Job<crate::transaction::Writer> = Box::new(move |writer, queues| {
            let value = writer.ok().and_then(crate::transaction::Writer::version);
            let _ = send.try_send(value);
            queues.probe_pending.store(false, Ordering::Release);
            queues.reader_wake.notify(1);
        });
        if self.writer.sender.try_send(job).is_err() {
            self.probe_pending.store(false, Ordering::Release);
            return None;
        }
        Some(recv)
    }

    /// Records that no draining write can still change a normal close into failure.
    pub(super) fn finish_writer(&self) {
        self.writer_done.store(true, Ordering::Release);
        self.reader_wake.notify(1);
    }

    /// Waits only on the reader thread, after rejecting pending operations.
    pub(super) fn terminal_cause(&self) -> Option<Error> {
        loop {
            let signal = self.reader_wake.listen();
            if self.writer_done.load(Ordering::Acquire) || self.lost() {
                return self.lost().then(|| Error::worker_lost(Operation::Read));
            }
            signal.wait();
        }
    }

    /// Wakes callers of jobs that cannot start, even if the other worker is busy.
    pub(super) fn reject_stopped(&self) {
        self.reader.reject_pending(self, Operation::Read);
        if self.lost() {
            self.writer.reject_pending(self, Operation::Write);
        }
    }

    /// Rejects calls from this owner's reader, writer, or close thread.
    pub(super) fn check_thread(&self, op: Operation) -> Result<(), Error> {
        let current = thread::current().id();
        if self.reader.worker.get() == Some(&current)
            || self.writer.worker.get() == Some(&current)
            || self.closer.get() == Some(&current)
        {
            return Err(Error::reentrant(op));
        }
        Ok(())
    }

    /// Waits without blocking an executor; the insertion is the admission point.
    pub(super) async fn submit<C>(
        &self,
        lane: &Lane<C>,
        op: Operation,
        mut job: Job<C>,
    ) -> Result<(), Error> {
        self.check_thread(op)?;
        loop {
            let changed = lane.space.listen();
            {
                let phase = self.phase.lock().expect("queue phase lock poisoned");
                match *phase {
                    Phase::Lost => return Err(Error::worker_lost(op)),
                    Phase::Closing => return Err(Error::closed(op)),
                    Phase::Open => {}
                }
                match lane.sender.try_send(job) {
                    Ok(()) => {
                        if op == Operation::Read {
                            self.reader_wake.notify(1);
                        }
                        return Ok(());
                    }
                    // Both endpoints live in this lane. Only stop() closes them,
                    // under the phase lock held here. An open lane can only be full.
                    Err(full) => job = full.into_inner(),
                }
            }
            changed.await;
        }
    }

    /// Orders the start of a dequeued job against close and worker failure.
    pub(super) fn start(&self, op: Operation) -> Result<(), Error> {
        match *self.phase.lock().expect("queue phase lock poisoned") {
            Phase::Open => Ok(()),
            Phase::Closing if op == Operation::Write => Ok(()),
            Phase::Closing => Err(Error::closed(op)),
            Phase::Lost => Err(Error::worker_lost(op)),
        }
    }

    /// Distinguishes an ordinary close from a worker failure after the cut.
    pub(super) fn stopped_error(&self, op: Operation) -> Error {
        if self.lost() {
            Error::worker_lost(op)
        } else {
            Error::closed(op)
        }
    }

    /// Reports whether either connection can no longer be trusted.
    pub(super) fn lost(&self) -> bool {
        *self.phase.lock().expect("queue phase lock poisoned") == Phase::Lost
    }
}
