//! Runs synchronous SQLite callbacks off the caller's executor.

mod queues;
#[cfg(test)]
mod tests;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use diesel::SqliteConnection;
use event_listener::{Event, Listener};
use futures_channel::oneshot;

use self::queues::{Job, Queues};
use crate::connection::{self, Migration, Setup};
use crate::registry::Registry;
use crate::temporary::Location;
use crate::{Error, ErrorKind, Operation, ReadResult, WriteError, transaction};

/// Substitutes a single native launching boundary in unit tests.
#[cfg(test)]
type Spawn = fn(&'static str, Box<dyn FnOnce() + Send>) -> std::io::Result<JoinHandle<()>>;

/// Starts native threads without boxing the task or storing a launcher in production.
#[derive(Clone, Copy, Default)]
struct Launcher {
    /// Supplies an isolated creation failure to one owner's tests.
    #[cfg(test)]
    substitute: Option<Spawn>,
}

impl Launcher {
    /// Names the worker without exposing the database path in thread dumps.
    fn spawn(
        self,
        name: &'static str,
        task: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<JoinHandle<()>> {
        let Self {
            #[cfg(test)]
            substitute,
        } = self;
        #[cfg(test)]
        if let Some(spawn) = substitute {
            return spawn(name, Box::new(task));
        }
        thread::Builder::new().name(name.into()).spawn(task)
    }
}

/// Keeps cleanup alive independently of any individual close future.
struct Owner {
    /// Uses the same native thread facility to join workers outside an executor.
    launcher: Launcher,
    /// Shared by workers, but does not retain their owning handle.
    queues: Arc<Queues>,
    /// The writer also joins the reader before returning.
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Records the end of the join attempt for late close callers.
    joined: OnceLock<Result<(), Error>>,
    /// Wakes all callers waiting for the same shutdown.
    finished: Event,
}

impl Drop for Owner {
    fn drop(&mut self) {
        // The writer will drain and join the reader even without an explicit close.
        self.queues.stop(false);
    }
}

/// Shares one reader and one writer across all clones.
#[derive(Clone)]
pub(crate) struct Workers(Arc<Owner>);

/// Keeps registration, sampling, reads, and publication on one native thread.
struct Reader {
    /// Owns all SQLite read transactions for this owner.
    conn: SqliteConnection,
    /// Shares one evaluation among subscribers to the same request.
    registry: Registry,
}

impl Workers {
    /// Opens the file off the caller's executor before accepting any work.
    pub(crate) async fn open(
        location: impl Into<Location>,
        create: bool,
        setup: Setup,
        migration: Option<Migration>,
        require_fts5: bool,
        capacity: usize,
    ) -> Result<Self, Error> {
        Self::open_with(
            location,
            create,
            setup,
            migration,
            require_fts5,
            capacity,
            Launcher::default(),
        )
        .await
    }

    /// Starts both native workers before returning the shared owner.
    async fn open_with(
        location: impl Into<Location>,
        create: bool,
        setup: Setup,
        migration: Option<Migration>,
        require_fts5: bool,
        capacity: usize,
        launcher: Launcher,
    ) -> Result<Self, Error> {
        let queues = Arc::new(Queues::new(capacity));
        let workers = Arc::clone(&queues);
        let location = location.into();
        let (opened, ready) = oneshot::channel();
        let handle = launcher
            .spawn("rca-sqlite-writer", move || {
                let _ = workers.writer.worker.set(thread::current().id());
                let mut opening = Some(opened);
                let result = location.with_file(|path| {
                    let unopened_reader = setup.configure.is_none() && setup.temp.reader.is_empty();
                    let unopened_writer = setup.configure.is_none()
                        && migration.is_none()
                        && setup.temp.writer.is_empty();
                    let mut setup = setup;
                    let mut write_policy = None;
                    let installer = setup.writer_policy.take();
                    let (writer, mut reader) = connection::open(
                        path,
                        create,
                        setup.configure.as_deref(),
                        migration,
                        require_fts5,
                        &setup.temp,
                        |writer| {
                            if unopened_writer {
                                let slot = crate::WriterPolicySlot {
                                    conn: writer,
                                    installed: &mut write_policy,
                                };
                                if let Some(install) = installer {
                                    install(slot);
                                } else if setup.track_keyed_updates {
                                    slot.track_statements();
                                }
                            }
                        },
                    )?;
                    let mut policy = None;
                    if unopened_reader {
                        let slot = crate::ReaderPolicySlot {
                            conn: &mut reader,
                            installed: &mut policy,
                        };
                        if let Some(install) = setup.reader_policy.take() {
                            install(slot);
                        } else if setup.track_keyed_updates {
                            let _ = slot.install_transparent();
                        }
                    }
                    drop(setup);
                    if let Some(writer) = &mut write_policy {
                        writer.reader.clone_from(&policy);
                    } else if let Some(reader) = policy.take() {
                        // This owner will never know which rows a writer changed.
                        reader.revoke();
                    }
                    let reading = Arc::clone(&workers);
                    let reader_worker = launcher
                        .spawn("rca-sqlite-reader", move || {
                            let _ = reading.reader.worker.set(thread::current().id());
                            serve_reader(reader, &reading, policy);
                        })
                        .map_err(|cause| {
                            Error::caused(Operation::Open, ErrorKind::Open, Box::new(cause))
                        })?;
                    // Join the reader before releasing the file, even on last-handle drop.
                    let _reader = std::mem::DropGuard::new(reader_worker, |handle| {
                        if let Some(payload) = join(handle, &workers) {
                            discard_payload(payload);
                        }
                    });
                    serve_writer(
                        writer,
                        write_policy,
                        &workers,
                        opening.take().expect("open reply belongs to writer"),
                    );
                    Ok(())
                });
                if let Some(reply) = opening {
                    // Report startup failure after the connections drop and cleanup runs.
                    let _ = reply.send(result);
                } else if let Err(error) = result {
                    let _ = workers.cleanup_error.set(error);
                }
            })
            .map_err(|cause| Error::caused(Operation::Open, ErrorKind::Open, Box::new(cause)))?;
        // Install last-drop cleanup before the first suspension. Cancelling open
        // cannot leave workers parked while the startup reply goes unclaimed.
        let workers = Self(Arc::new(Owner {
            launcher,
            queues,
            thread: Mutex::new(Some(handle)),
            joined: OnceLock::new(),
            finished: Event::new(),
        }));
        ready
            .await
            .map_err(|oneshot::Canceled| Error::worker_lost(Operation::Open))??;
        Ok(workers)
    }

    /// Runs a fresh typed request under the same reader policy as a subscription.
    pub(crate) async fn read_request<R: crate::Request>(
        &self,
        request: R,
    ) -> ReadResult<R::Output> {
        self.on_reader(move |reader, _| reader.registry.read_request(&mut reader.conn, &request))
            .await
    }

    /// Runs the callback inside a fresh reader transaction.
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&mut SqliteConnection) -> ReadResult<T> + Send + 'static,
    ) -> ReadResult<T> {
        self.on_reader(move |reader, _| {
            reader.registry.release_policy();
            transaction::read(&mut reader.conn, read)
        })
        .await
    }

    /// Executes a registration or refresh, rejecting one overtaken by close.
    pub(crate) async fn reader_job<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut SqliteConnection, &mut Registry) -> ReadResult<T> + Send + 'static,
    ) -> ReadResult<T> {
        self.on_reader(move |reader, queues| {
            let result = job(&mut reader.conn, &mut reader.registry)?;
            Ok(queues.start(Operation::Read).and(Ok(result)))
        })
        .await
    }

    /// Prompts the reader to retire released subscriptions without taking a queue slot.
    pub(crate) fn wake_reader(&self) {
        self.0.queues.reader_wake.notify(1);
    }

    /// Runs a reader job. A panic or an unusable connection stops both workers.
    async fn on_reader<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut Reader, &Queues) -> transaction::Attempt<T> + Send + 'static,
    ) -> ReadResult<T> {
        let (reply, answer) = oneshot::channel();
        let job: Job<Reader> = Box::new(move |reader, queues| {
            let result = reader.and_then(|reader| {
                catch_unwind(AssertUnwindSafe(|| run(reader, queues)))
                    .unwrap_or_else(|_| Err(Error::worker_lost(Operation::Read)))
                    .inspect_err(|_| queues.stop(true))?
            });
            let _ = reply.send(result);
        });
        let queues = &self.0.queues;
        queues.submit(&queues.reader, Operation::Read, job).await?;
        answer
            .await
            .map_err(|oneshot::Canceled| Error::worker_lost(Operation::Read))?
    }

    /// Runs a write transaction. Dropping the reply does not cancel an admitted write.
    pub(crate) async fn write<T: Send + 'static, E: Send + 'static>(
        &self,
        write: impl FnOnce(&mut SqliteConnection) -> Result<T, E> + Send + 'static,
    ) -> Result<T, WriteError<E>> {
        self.write_job(
            move |conn| conn.write(write),
            |value, queues| {
                queues.committed_broad();
                value
            },
        )
        .await
    }

    /// Executes the normal typed statement on the original managed writer.
    pub(crate) async fn execute_statement<Q: crate::DatabaseStatement>(
        &self,
        query: Q,
    ) -> Result<usize, WriteError<diesel::result::Error>> {
        self.write_job(
            move |conn| conn.execute_statement(query),
            |(count, changes), queues| {
                queues.committed(changes);
                count
            },
        )
        .await
    }

    /// Returns the sample taken before admissions, without asking a busy writer.
    pub(crate) fn initial_writer_version(&self) -> Option<i64> {
        self.0.queues.initial_writer_version()
    }

    /// A public reader never waits synchronously for a writer to answer.
    pub(crate) fn probe_writer(&self) -> Option<std::sync::mpsc::Receiver<Option<i64>>> {
        self.0.queues.probe_writer()
    }

    /// Lets the deterministic reader-loop test advance the actual notification queue.
    #[cfg(test)]
    pub(crate) fn take_test_changes(&self) -> crate::changes::Changes {
        self.0.queues.take_changes()
    }

    /// Records a successful write's changes before sending the reply.
    async fn write_job<T: Send + 'static, E: Send + 'static, R>(
        &self,
        run: impl FnOnce(&mut transaction::Writer) -> Result<R, WriteError<E>> + Send + 'static,
        committed: impl FnOnce(R, &Queues) -> T + Send + 'static,
    ) -> Result<T, WriteError<E>> {
        let (reply, answer) = oneshot::channel();
        let job: Job<transaction::Writer> = Box::new(move |conn, queues| {
            let result = match conn {
                Err(error) => Err(WriteError::Database(error)),
                Ok(conn) => catch_unwind(AssertUnwindSafe(|| run(conn))).unwrap_or_else(|_| {
                    Err(WriteError::Indeterminate {
                        reason: None,
                        error: Error::worker_lost(Operation::Write),
                    })
                }),
            };
            let result = result.map(|value| committed(value, queues));
            match &result {
                Err(WriteError::Indeterminate { .. }) => queues.stop(true),
                Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost => {
                    queues.stop(true);
                }
                _ => {}
            }
            let _ = reply.send(result);
        });
        let queues = &self.0.queues;
        queues
            .submit(&queues.writer, Operation::Write, job)
            .await
            .map_err(WriteError::Database)?;
        answer
            .await
            .map_err(|oneshot::Canceled| WriteError::Indeterminate {
                reason: None,
                error: Error::worker_lost(Operation::Write),
            })?
    }

    /// Stops admission once and joins both native workers off the executor.
    pub(crate) async fn close(&self) -> Result<(), Error> {
        let owner = &self.0;
        owner.queues.check_thread(Operation::Close)?;
        owner.queues.stop(false);
        let handle = owner
            .thread
            .lock()
            .expect("worker join lock poisoned")
            .take();
        if let Some(handle) = handle {
            let cleanup = Arc::clone(owner);
            let joining = owner.launcher.spawn("rca-sqlite-close", move || {
                let _ = cleanup.queues.closer.set(thread::current().id());
                cleanup.queues.reject_stopped();
                let panic = join(handle, &cleanup.queues);
                let _ = cleanup.joined.set(Ok(()));
                cleanup.finished.notify(usize::MAX);
                if let Some(payload) = panic {
                    discard_payload(payload);
                }
            });
            if let Err(cause) = joining {
                // No join was possible, but the two healthy workers still own
                // their queues. Do not discard writes they have already accepted.
                let _ = owner.joined.set(Err(Error::caused(
                    Operation::Close,
                    ErrorKind::WorkerLost,
                    Box::new(cause),
                )));
                owner.finished.notify(usize::MAX);
            }
        }
        loop {
            let finished = owner.finished.listen();
            if let Some(result) = owner.joined.get() {
                result.clone()?;
                break;
            }
            finished.await;
        }
        if let Some(error) = owner.queues.cleanup_error.get() {
            return Err(error.clone());
        }
        if owner.queues.lost() {
            return Err(Error::worker_lost(Operation::Close));
        }
        Ok(())
    }
}

/// Promotes an unexpected thread exit to owner loss before reporting shutdown.
fn join(handle: JoinHandle<()>, queues: &Queues) -> Option<Box<dyn std::any::Any + Send>> {
    handle.join().inspect_err(|_| queues.stop(true)).err()
}

/// Also drops any panic raised by the preceding payload's destructor.
pub(crate) fn discard_payload(payload: Box<dyn std::any::Any + Send>) {
    if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload)))
        && let Err(recursive) = catch_unwind(AssertUnwindSafe(|| drop(secondary)))
    {
        // Both application destructors themselves panicked. The new payload
        // can repeat this chain indefinitely. Do not run that third destructor
        // or strand another caller. Ordinary panic payloads are always dropped.
        std::mem::forget(recursive);
    }
}

/// Discards the connection on worker loss instead of continuing after an unwind.
fn serve_writer(
    mut conn: SqliteConnection,
    mut policy: Option<crate::writer_policy::WriterPolicy>,
    queues: &Queues,
    opened: oneshot::Sender<Result<(), Error>>,
) {
    let outcome = catch_unwind(AssertUnwindSafe(move || {
        if let Some(initial_version) = policy.as_mut().and_then(|policy| policy.start(&mut conn)) {
            queues.enable_writer_probe(initial_version);
        }
        let mut conn = transaction::Writer::new(conn);
        conn.policy = policy;
        // The startup reply can run the caller's waker after the reader has
        // started. Its unwind must stop admissions and wake the reader too.
        let _ = opened.send(Ok(()));
        while let Some(job) = queues.writer.receive(queues, Operation::Write) {
            let start = queues.start(Operation::Write);
            job(start.map(|()| &mut conn), queues);
            if queues.lost() {
                break;
            }
        }
    }));
    if outcome.is_err() {
        queues.stop(true);
    }
    if queues.lost() {
        queues.reject_stopped();
    }
    queues.finish_writer();
    if let Err(payload) = outcome {
        discard_payload(payload);
    }
}

/// Interleaves one admitted job with one bounded turn of live-query work.
fn serve_reader(
    conn: SqliteConnection,
    queues: &Queues,
    policy: Option<crate::ReaderPolicyReceipt>,
) {
    let mut reader = Reader {
        conn,
        registry: Registry::with_policy(policy),
    };
    let outcome = catch_unwind(AssertUnwindSafe(|| -> Result<(), Error> {
        loop {
            // Listen before inspecting any state. A commit or lease release
            // during a query leaves a signal for the next iteration.
            let wake = queues.reader_wake.listen();
            if queues.start(Operation::Read).is_err() {
                return Ok(());
            }
            reader.registry.invalidate_changes(queues.take_changes());
            let deadline = reader.registry.maintain(&mut reader.conn, Instant::now())?;
            let job = if let Some(deadline) = deadline {
                let Some(job) = queues.reader.try_receive() else {
                    let _ = wake.wait_deadline(deadline);
                    continue;
                };
                job
            } else {
                // No live query needs a commit notification. Only a reader job
                // or a closed job queue needs to wake this thread.
                drop(wake);
                let Some(job) = queues.reader.receive(queues, Operation::Read) else {
                    return Ok(());
                };
                // The first subscription takes a fresh snapshot. A commit
                // made during that snapshot must stay dirty for the next turn.
                let _ = queues.take_changes();
                job
            };
            let start = queues.start(Operation::Read);
            reader.registry.interrupt_cut();
            job(start.map(|()| &mut reader), queues);
        }
    }));
    let (failure, panic) = match outcome {
        Ok(result) => (result.err(), None),
        Err(payload) => (Some(Error::worker_lost(Operation::Read)), Some(payload)),
    };
    if failure.is_some() {
        queues.stop(true);
    }
    queues.reject_stopped();
    if reader
        .registry
        .close(failure.or_else(|| queues.terminal_cause()).as_ref())
        .is_err()
    {
        queues.stop(true);
    }
    if let Some(payload) = panic {
        discard_payload(payload);
    }
}
