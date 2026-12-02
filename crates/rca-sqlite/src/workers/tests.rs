//! Challenges the native launch boundary and failures occurring between queue operations.

mod faults;

use std::error::Error as _;
use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::{Launcher, Spawn, Workers};
use crate::{ErrorKind, Operation};

/// Fails lost-wake tests instead of keeping the test host alive indefinitely.
const LIMIT: Duration = Duration::from_secs(10);

#[test]
fn a_reader_only_installation_cannot_certify_changes_for_an_untracked_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader-only.sqlite");
    let (send, installed) = std::sync::mpsc::channel();
    let owner = wait(
        crate::Database::builder(path)
            .create_if_missing(true)
            .install_reader_policy(move |slot| {
                let receipt = slot.install_transparent();
                assert!(receipt.active());
                send.send(receipt).unwrap();
            })
            .open(),
    )
    .unwrap();
    let receipt = installed.recv_timeout(LIMIT).unwrap();
    assert!(!receipt.active());
    assert_eq!(owner.workers.initial_writer_version(), None);
    assert!(owner.workers.probe_writer().is_none());
    wait(owner.close()).unwrap();
}

#[test]
fn broad_commits_wake_once_until_the_reader_takes_the_batch() {
    use futures_util::FutureExt as _;

    use super::queues::Queues;
    use crate::changes::Changes;

    let queues = Queues::new(1);
    let first = queues.reader_wake.listen();
    queues.committed(Changes::All);
    assert_eq!(first.now_or_never(), Some(()));

    let duplicate = queues.reader_wake.listen();
    queues.committed(Changes::All);
    assert_eq!(duplicate.now_or_never(), None);
    assert_eq!(queues.take_changes(), Changes::All);

    let next = queues.reader_wake.listen();
    queues.committed(Changes::All);
    assert_eq!(next.now_or_never(), Some(()));
    assert_eq!(queues.take_changes(), Changes::All);
    assert_eq!(queues.take_changes(), Changes::None);
}

#[test]
fn a_writer_probe_retries_after_a_full_lane_without_admitting_a_duplicate() {
    use diesel::{Connection as _, SqliteConnection};

    use super::queues::Queues;
    use crate::{WriterPolicySlot, transaction::Writer};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("probe.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    let mut policy = None;
    WriterPolicySlot {
        conn: &mut conn,
        installed: &mut policy,
    }
    .track_statements();
    policy.as_mut().unwrap().start(&mut conn);
    let mut writer = Writer::new(conn);
    writer.policy = policy;
    let opening = writer.version().unwrap();
    let queues = Queues::new(1);
    queues.enable_writer_probe(opening);

    // A separate admitted job occupies the only slot.
    wait(queues.submit(
        &queues.writer,
        Operation::Write,
        Box::new(move |writer, _| assert_eq!(writer.unwrap().version(), Some(opening))),
    ))
    .unwrap();
    assert!(queues.probe_writer().is_none());
    queues.writer.try_receive().unwrap()(Ok(&mut writer), &queues);

    let reply = queues
        .probe_writer()
        .expect("probe can retry after the lane drains");
    let probe = queues.writer.try_receive().unwrap();
    assert!(queues.probe_writer().is_none(), "dequeue is not completion");

    // Only the original writer can report how an outside commit changed its sample.
    let outside = rusqlite::Connection::open(&path).unwrap();
    outside
        .execute("CREATE TABLE committed(id INTEGER)", [])
        .unwrap();
    probe(Ok(&mut writer), &queues);
    let sampled = reply.recv_timeout(LIMIT).unwrap().unwrap();
    assert_ne!(sampled, opening);
    assert_eq!(writer.version(), Some(sampled));
}

struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn wait<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut future = pin!(future);
    let end = Instant::now() + LIMIT;
    loop {
        if let Poll::Ready(answer) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return answer;
        }
        let remaining = end.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "worker did not complete");
        thread::park_timeout(remaining);
    }
}

fn pending<F: Future>(future: Pin<&mut F>, waker: &Waker) {
    assert!(future.poll(&mut Context::from_waker(waker)).is_pending());
}

fn open(spawn: Spawn) -> (tempfile::TempDir, Workers) {
    let dir = tempfile::tempdir().unwrap();
    let workers = wait(Workers::open_with(
        dir.path().join("workers.sqlite"),
        true,
        crate::connection::Setup::default(),
        None,
        false,
        1,
        Launcher {
            substitute: Some(spawn),
        },
    ))
    .unwrap();
    (dir, workers)
}

fn spawn_native(name: &'static str, task: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
    Launcher::default().spawn(name, task)
}

/// Refuses launches with the selected name and starts all other threads.
fn launch_except(
    name: &'static str,
    job: Box<dyn FnOnce() + Send>,
    refused: &str,
) -> io::Result<JoinHandle<()>> {
    if name == refused {
        Err(io::ErrorKind::WouldBlock.into())
    } else {
        spawn_native(name, job)
    }
}

#[test]
fn native_launch_errors_retain_their_source_and_allow_reopening_the_file() {
    let spawns: [Spawn; 2] = [
        |name, job| launch_except(name, job, "rca-sqlite-writer"),
        |name, job| launch_except(name, job, "rca-sqlite-reader"),
    ];
    for spawn in spawns {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("launch.sqlite");
        let Err(error) = wait(Workers::open_with(
            path.clone(),
            true,
            crate::connection::Setup::default(),
            None,
            false,
            1,
            Launcher {
                substitute: Some(spawn),
            },
        )) else {
            panic!("owner escaped without both workers");
        };
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Open, ErrorKind::Open)
        );
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let retry = wait(Workers::open(
            path,
            true,
            crate::connection::Setup::default(),
            None,
            false,
            1,
        ))
        .unwrap();
        wait(retry.close()).unwrap();
    }
}

#[test]
fn failed_join_launch_never_reports_a_successful_close() {
    use diesel::connection::SimpleConnection;

    let (dir, workers) = open(|name, job| launch_except(name, job, "rca-sqlite-close"));
    let oracle = rusqlite::Connection::open(dir.path().join("workers.sqlite")).unwrap();
    let (entered, started) = std::sync::mpsc::channel();
    let (resume, parked) = std::sync::mpsc::channel();
    let mut running = Box::pin(workers.write(move |_| {
        entered.send(()).unwrap();
        parked.recv_timeout(LIMIT).unwrap();
        Ok::<_, ()>(())
    }));
    pending(running.as_mut(), Waker::noop());
    started.recv_timeout(LIMIT).unwrap();
    let mut queued = Box::pin(workers.write(|conn| conn.batch_execute("PRAGMA user_version = 37")));
    pending(queued.as_mut(), Waker::noop());
    let error = wait(workers.close()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WorkerLost);
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    let failure = wait(workers.read(|_| Ok(()))).unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::Closed);
    resume.send(()).unwrap();
    wait(running).unwrap();
    wait(queued).unwrap();
    let version: i32 = oracle
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 37);
    assert_eq!(wait(workers.close()).unwrap_err(), error);
}

#[test]
fn unexpected_thread_exit_is_visible_to_the_joining_owner() {
    fn spawn(name: &'static str, job: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
        spawn_native(
            name,
            Box::new(move || {
                job();
                // Both native join sites receive an actual failed JoinHandle.
                if matches!(name, "rca-sqlite-writer" | "rca-sqlite-reader") {
                    std::panic::panic_any(faults::PanicOnDrop);
                }
            }),
        )
    }
    let (_dir, workers) = open(spawn);
    assert_eq!(
        wait(workers.close()).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );
}

#[test]
fn recursively_panicking_payloads_cannot_block_cleanup() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Again(&'static AtomicUsize);
    impl Drop for Again {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
            std::panic::panic_any(Self(self.0));
        }
    }
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    let (done, finished) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        super::discard_payload(Box::new(Again(&DROPS)));
        done.send(()).unwrap();
    });
    finished.recv_timeout(LIMIT).unwrap();
    worker.join().unwrap();
    assert_eq!(DROPS.load(Ordering::Relaxed), 2);
}

#[test]
fn lost_startup_reply_fails_open_instead_of_publishing_a_partial_owner() {
    let dir = tempfile::tempdir().unwrap();
    let setup = crate::connection::Setup {
        configure: Some(Box::new(
            |_: &mut diesel::SqliteConnection| -> Result<(), crate::error::BoxError> {
                panic!("application setup unwound before startup acknowledgement");
            },
        )),
        ..crate::connection::Setup::default()
    };
    let Err(error) = wait(Workers::open(
        dir.path().join("setup.sqlite"),
        true,
        setup,
        None,
        false,
        1,
    )) else {
        panic!("setup panic must fail open");
    };
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Open, ErrorKind::WorkerLost)
    );
}
