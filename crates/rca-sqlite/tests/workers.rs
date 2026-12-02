//! Challenges queue admission, worker failure, and cleanup through the public owner.

#[path = "workers/startup.rs"]
mod startup;

use std::cell::RefCell;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use diesel::connection::SimpleConnection;
use diesel::{QueryableByName, sql_types::BigInt};
use rca_sqlite::{Database, Error, ErrorKind, QueryState, ReadResult, Request, WriteError};
use rusqlite::Connection;

/// Bounds test failures; no assertion treats elapsed time as progress.
const DEADLINE: Duration = Duration::from_secs(10);

/// Coalesces wakeups while the testing thread checks a completion.
struct Signal(mpsc::SyncSender<()>);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

/// Polls until a real completion, with a watchdog for lost-wake regressions.
fn wait<F: Future>(future: F) -> F::Output {
    let (signal, notified) = mpsc::sync_channel(1);
    let waker = Waker::from(Arc::new(Signal(signal)));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
            return result;
        }
        notified
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("worker did not wake its waiting caller");
    }
}

/// Starts one future and proves it has not returned before the next test step.
fn pending<F: Future>(future: Pin<&mut F>) {
    assert!(
        future
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

/// Opens a single-slot owner and a separate connection for committed-row checks.
fn open() -> (tempfile::TempDir, Database, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let db = wait(
        Database::builder(&path)
            .queue_capacity(NonZeroUsize::MIN)
            .create_if_missing(true)
            .migrate(|conn| conn.batch_execute("CREATE TABLE events(id INTEGER PRIMARY KEY)"))
            .open(),
    )
    .unwrap();
    let oracle = Connection::open(path).unwrap();
    (dir, db, oracle)
}

/// Reads the exact effects, not just a row count or a write acknowledgement.
fn ids(oracle: &Connection) -> Vec<i64> {
    oracle
        .prepare("SELECT id FROM events ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn dropped_close_waiter_stops_admission_and_drains_only_admitted_writes() {
    let (_dir, db, oracle) = open();
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut writing = Box::pin(db.write(move |conn| {
        conn.batch_execute("INSERT INTO events VALUES (1)")?;
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        Ok::<_, diesel::result::Error>(())
    }));
    pending(writing.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    let mut accepted =
        Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (2)")));
    pending(accepted.as_mut());
    drop(accepted);
    let mut cancelled =
        Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (3)")));
    pending(cancelled.as_mut());
    drop(cancelled);
    let mut unadmitted =
        Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (4)")));
    pending(unadmitted.as_mut());

    // A blocked writer does not prevent the independent reader from starting.
    let (entered, started) = mpsc::channel();
    let (release_read, resume) = mpsc::channel();
    let mut reading = Box::pin(db.read_with(move |_| {
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        Ok(17)
    }));
    pending(reading.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    let mut stale = Box::pin(db.read_with::<()>(|_| panic!("queued read started after close")));
    pending(stale.as_mut());
    assert_eq!(ids(&oracle), Vec::<i64>::new());

    let other = db.clone();
    let mut closing = Box::pin(other.close());
    pending(closing.as_mut());
    drop(closing);
    assert_eq!(wait(stale).unwrap_err().kind(), ErrorKind::Closed);
    assert!(
        matches!(wait(unadmitted), Err(WriteError::Database(error)) if error.kind() == ErrorKind::Closed)
    );
    assert_eq!(
        wait(other.read_with(|_| Ok(()))).unwrap_err().kind(),
        ErrorKind::Closed
    );
    let mut repeated = Box::pin(db.close());
    pending(repeated.as_mut());
    release.send(()).unwrap();
    release_read.send(()).unwrap();
    wait(writing).unwrap();
    assert_eq!(wait(reading).unwrap(), 17);
    wait(repeated).unwrap();
    wait(other.close()).unwrap();
    assert_eq!(ids(&oracle), [1, 2]);
}

#[test]
fn writer_unwind_distinguishes_started_from_queued_transactions() {
    let (_dir, db, oracle) = open();
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut running = Box::pin(db.write(move |conn| -> Result<(), diesel::result::Error> {
        conn.batch_execute("INSERT INTO events VALUES (5)")?;
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        panic!("unwind the writer inside its transaction");
    }));
    pending(running.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    let mut queued = Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (6)")));
    pending(queued.as_mut());
    release.send(()).unwrap();
    assert!(matches!(
        wait(running),
        Err(WriteError::Indeterminate { reason: None, .. })
    ));
    assert!(
        matches!(wait(queued), Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost)
    );
    assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
    assert_eq!(ids(&oracle), Vec::<i64>::new());
}

#[test]
fn reader_loss_rejects_an_unstarted_write_while_the_writer_is_busy() {
    let (_dir, db, oracle) = open();
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut running = Box::pin(db.write(move |conn| {
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        conn.batch_execute("INSERT INTO events VALUES (7)")
    }));
    pending(running.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    let mut queued = Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (8)")));
    pending(queued.as_mut());
    let failure =
        wait(db.read_with::<()>(|_| panic!("unwind the independent reader"))).unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::WorkerLost);
    assert!(
        matches!(wait(queued), Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost)
    );
    release.send(()).unwrap();
    wait(running).unwrap();
    assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
    assert_eq!(ids(&oracle), [7]);
}

#[test]
fn rejects_same_owner_reentry_but_allows_an_independent_owner() {
    let (dir, db, _oracle) = open();
    let other = wait(Database::open(dir.path().join("queue.sqlite"))).unwrap();
    let same = db.clone();
    wait(db.read_with(move |_| {
        assert_eq!(wait(same.close()).unwrap_err().kind(), ErrorKind::Reentrant);
        let nested = wait(same.write(|_| Ok::<_, ()>(())));
        assert!(matches!(nested, Err(WriteError::Database(error)) if error.kind() == ErrorKind::Reentrant));
        assert_eq!(wait(other.read_with(|_| Ok(19)))?, 19);
        Ok(())
    })).unwrap();
    let same = db.clone();
    wait(db.write(move |_| {
        assert_eq!(
            wait(same.read_with(|_| Ok(()))).unwrap_err().kind(),
            ErrorKind::Reentrant
        );
        Ok::<_, ()>(())
    }))
    .unwrap();
    wait(db.close()).unwrap();
}

/// Simulates a query whose other data source lost its worker.
#[derive(PartialEq, Eq)]
struct ForeignFailure(Error);

impl Hash for ForeignFailure {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(&self.0.kind()).hash(state);
    }
}

impl Request for ForeignFailure {
    type Output = ();

    fn fetch(&self, _: &mut diesel::SqliteConnection) -> ReadResult<()> {
        Err(self.0.clone())
    }
}

/// Supplies a known last-good value before a draining write fails.
#[derive(PartialEq, Eq, Hash)]
struct Answer;

impl Request for Answer {
    type Output = i32;

    fn fetch(&self, _: &mut diesel::SqliteConnection) -> ReadResult<i32> {
        Ok(37)
    }
}

#[test]
fn a_panicking_terminal_waker_does_not_strand_other_policies_or_keys() {
    struct BadPayload;
    impl Drop for BadPayload {
        fn drop(&mut self) {
            panic!("terminal waker's panic payload also unwound on drop");
        }
    }
    struct PanicWake;
    impl Wake for PanicWake {
        fn wake(self: Arc<Self>) {
            std::panic::panic_any(BadPayload);
        }
    }
    #[derive(PartialEq, Eq, Hash)]
    struct Other;
    impl Request for Other {
        type Output = i32;
        fn fetch(&self, _: &mut diesel::SqliteConnection) -> ReadResult<i32> {
            Ok(41)
        }
    }

    let (_dir, db, _oracle) = open();
    let mut first = wait(db.observe_latest(Answer)).unwrap();
    let mut peers = [
        wait(db.observe_latest(Answer)).unwrap(),
        wait(db.observe(Answer)).unwrap(),
        wait(db.observe_latest(Other)).unwrap(),
    ];
    assert!(matches!(wait(first.next()), Some(QueryState::Ready(_))));
    for peer in &mut peers {
        assert!(matches!(wait(peer.next()), Some(QueryState::Ready(_))));
    }

    let mut bad = Box::pin(first.next());
    let waker = Waker::from(Arc::new(PanicWake));
    assert!(
        bad.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let mut waiting = Vec::new();
    for peer in &mut peers {
        let mut next = Box::pin(peer.next());
        let (signal, notified) = mpsc::sync_channel(1);
        let waker = Waker::from(Arc::new(Signal(signal)));
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        waiting.push((next, notified));
    }

    assert_eq!(wait(db.close()).unwrap_err().kind(), ErrorKind::WorkerLost);
    assert!(matches!(wait(bad), Some(QueryState::Closed(None, Some(last))) if *last == 37));
    for ((next, notified), expected) in waiting.into_iter().zip([37, 37, 41]) {
        notified
            .try_recv()
            .expect("terminal publication must wake every parked peer");
        let Some(QueryState::Closed(cause, Some(last))) = wait(next) else {
            panic!("expected the peer's terminal state");
        };
        assert_eq!(*last, expected);
        // The first key committed its normal terminal state before the waker panicked.
        assert_eq!(
            cause.map(|error| error.kind()),
            (expected == 41).then_some(ErrorKind::WorkerLost)
        );
    }
    for peer in &mut peers {
        assert!(wait(peer.next()).is_none());
    }
}

#[test]
fn a_failure_during_close_reaches_the_only_terminal_lease_state() {
    let (_dir, db, _oracle) = open();
    let mut live = wait(db.observe(Answer)).unwrap();
    assert!(matches!(wait(live.next()), Some(QueryState::Ready(value)) if *value == 37));
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut running = Box::pin(db.write(move |_| -> Result<(), ()> {
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        panic!("a write admitted before close failed while draining");
    }));
    pending(running.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    let mut closing = Box::pin(db.close());
    pending(closing.as_mut());
    assert_eq!(
        wait(db.read_with(|_| Ok(()))).unwrap_err().kind(),
        ErrorKind::Closed
    );
    release.send(()).unwrap();
    assert!(matches!(
        wait(running),
        Err(WriteError::Indeterminate { .. })
    ));
    assert_eq!(wait(closing).unwrap_err().kind(), ErrorKind::WorkerLost);
    assert!(
        matches!(wait(live.next()), Some(QueryState::Closed(Some(cause), Some(last)))
        if cause.kind() == ErrorKind::WorkerLost && *last == 37)
    );
    assert!(wait(live.next()).is_none());
}

#[test]
fn returning_another_owners_failure_does_not_retire_the_healthy_reader() {
    let (_dir, db, oracle) = open();
    let (_other_dir, other, _other_oracle) = open();
    let foreign = wait(other.read_with::<()>(|_| panic!("lose the foreign reader"))).unwrap_err();
    assert_eq!(foreign.kind(), ErrorKind::WorkerLost);
    assert_eq!(
        wait(other.close()).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );

    let fresh = wait(db.read(ForeignFailure(foreign.clone()))).unwrap_err();
    assert_eq!(fresh, foreign);
    let live = wait(db.observe(ForeignFailure(foreign.clone()))).unwrap();
    assert!(matches!(live.snapshot(), QueryState::Failed(error, None) if error == foreign));
    assert!(matches!(wait(live.refresh()), QueryState::Failed(error, None) if error == foreign));
    wait(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (10)"))).unwrap();
    assert_eq!(wait(db.read_with(|_| Ok(23))).unwrap(), 23);
    wait(db.close()).unwrap();
    assert_eq!(ids(&oracle), [10]);
}

/// Records actual worker thread exits, independently of database replies.
struct Exit(mpsc::Sender<()>);

impl Drop for Exit {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

thread_local! {
    /// Drops only when the native test worker exits.
    static EXIT: RefCell<Option<Exit>> = const { RefCell::new(None) };
}

#[test]
fn last_owner_drop_drains_the_queue_and_releases_both_threads() {
    let (_dir, db, oracle) = open();
    let (exiting, exited) = mpsc::channel();
    let reader_exit = exiting.clone();
    wait(db.read_with(move |_| {
        EXIT.set(Some(Exit(reader_exit)));
        Ok(())
    }))
    .unwrap();
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut running = Box::pin(db.write(move |_| {
        EXIT.set(Some(Exit(exiting)));
        entered.send(()).unwrap();
        resume.recv_timeout(DEADLINE).unwrap();
        Ok::<_, ()>(())
    }));
    pending(running.as_mut());
    started.recv_timeout(DEADLINE).unwrap();
    drop(running);
    let mut queued = Box::pin(db.write(|conn| conn.batch_execute("INSERT INTO events VALUES (9)")));
    pending(queued.as_mut());
    drop(queued);
    drop(db);
    release.send(()).unwrap();
    exited.recv_timeout(DEADLINE).unwrap();
    exited.recv_timeout(DEADLINE).unwrap();
    assert_eq!(ids(&oracle), [9]);
}

/// Decodes actual file state rather than a synthetic callback counter.
#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    value: i64,
}

fn count(conn: &mut diesel::SqliteConnection) -> ReadResult<i64> {
    use diesel::RunQueryDsl;

    Ok(diesel::sql_query("SELECT count(*) AS value FROM events")
        .get_result::<Count>(conn)?
        .value)
}

/// Gives the writer a chance to commit while this snapshot is still pinned.
struct Turn {
    offset: i64,
    count: i64,
    resume: mpsc::Sender<()>,
}

/// Returns the row count plus its key. The gates do not change its result.
struct CountFrom {
    offset: i64,
    park: Arc<AtomicBool>,
    turns: mpsc::Sender<Turn>,
}

impl PartialEq for CountFrom {
    fn eq(&self, other: &Self) -> bool {
        self.offset == other.offset
    }
}

impl Eq for CountFrom {}

impl Hash for CountFrom {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.offset.hash(state);
    }
}

impl Request for CountFrom {
    type Output = i64;

    fn fetch(&self, conn: &mut diesel::SqliteConnection) -> ReadResult<i64> {
        let count = count(conn)?;
        if self.park.load(Ordering::Acquire) {
            let (resume, released) = mpsc::channel();
            self.turns
                .send(Turn {
                    offset: self.offset,
                    count,
                    resume,
                })
                .unwrap();
            released
                .recv_timeout(DEADLINE)
                .expect("writer did not release the snapshot");
        }
        Ok(self.offset + count)
    }
}

#[test]
fn continuing_commits_allow_the_last_key_and_an_admitted_fresh_read_to_finish() {
    // Two complete passes leave room for coalescing, without relying on elapsed
    // time or demanding that the reader publish every write.
    const KEYS: i64 = 6;
    let (_dir, db, oracle) = open();
    let park = Arc::new(AtomicBool::new(false));
    let (turns, entered) = mpsc::channel();
    let leases: Vec<_> = (0..KEYS)
        .map(|offset| {
            wait(db.observe(CountFrom {
                offset,
                park: Arc::clone(&park),
                turns: turns.clone(),
            }))
            .unwrap()
        })
        .collect();
    let last = leases.last().unwrap();
    assert!(matches!(last.snapshot(), QueryState::Ready(value) if *value == KEYS - 1));

    let commit =
        || wait(db.write(|conn| conn.batch_execute("INSERT INTO events DEFAULT VALUES"))).unwrap();
    park.store(true, Ordering::Release);
    commit();
    let mut committed = 1;
    let mut turn = entered.recv_timeout(DEADLINE).unwrap();
    // The sole reader is inside a query and its queue is empty. One poll
    // admits this read but cannot execute it yet.
    let mut read = Box::pin(db.read_with(count));
    pending(read.as_mut());
    let mut fresh = None;
    let mut visited = Vec::new();
    let mut late = None;
    for _ in 0..2 * KEYS {
        visited.push(turn.offset);
        assert_eq!(turn.count, committed);
        if fresh.is_none()
            && let Poll::Ready(result) = read.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        {
            fresh = Some(result.unwrap());
        }
        if let QueryState::Ready(value) = last.snapshot()
            && *value > KEYS - 1
        {
            late = Some(*value - (KEYS - 1));
        }
        if fresh.is_some() && late.is_some() {
            break;
        }
        // Another commit is acknowledged before this refresh may publish.
        // Resetting the pass cursor here would repeatedly select the first key.
        commit();
        committed += 1;
        turn.resume.send(()).unwrap();
        turn = entered.recv_timeout(DEADLINE).unwrap();
    }

    park.store(false, Ordering::Release);
    turn.resume.send(()).unwrap();
    wait(db.close()).unwrap();
    assert_eq!(
        oracle
            .query_row("SELECT count(*) FROM events", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        committed
    );
    assert!(
        fresh.is_some_and(|count| (2..=committed).contains(&count)),
        "admitted read starved: {visited:?}"
    );
    assert!(
        late.is_some_and(|count| (1..=committed).contains(&count)),
        "last key starved: {visited:?}"
    );
}
