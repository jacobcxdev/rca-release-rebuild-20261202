//! Checks observed answers against another connection and an independently committing process.

#[path = "live_queries/field_demand.rs"]
mod field_demand;
#[path = "live_queries/fields.rs"]
mod fields;
#[path = "live_queries/managed_search.rs"]
mod managed_search;
#[path = "live_queries/monitoring.rs"]
mod monitoring;
#[path = "live_queries/registration.rs"]
mod registration;
#[path = "live_queries/tracked_family.rs"]
mod tracked_family;

use std::error::Error as _;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::pin::pin;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};
use std::{env, io, thread};

use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Integer, Text},
};
use rca_sqlite::{Database, ErrorKind, Observation, QueryState, ReadError, ReadResult, Request};
use rusqlite::Connection;

// A failure bound, not the expected notification latency.
const LIMIT: Duration = Duration::from_secs(10);

/// Polls again only after a real wake; a missing final wake fails the test.
fn bounded<F: Future>(future: F) -> F::Output {
    struct Signal(mpsc::SyncSender<()>);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.0.try_send(());
        }
    }
    let (wake, signalled) = mpsc::sync_channel(1);
    let waker = Waker::from(Arc::new(Signal(wake)));
    let mut future = pin!(future);
    let end = Instant::now() + LIMIT;
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        signalled
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .expect("database future stalled");
        assert!(
            Instant::now() < end,
            "database future kept waking without completing"
        );
    }
}

fn open(path: &Path) -> (Database, Connection) {
    let oracle = Connection::open(path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE lists(id INTEGER PRIMARY KEY, visible INTEGER NOT NULL);
             CREATE TABLE cards(id INTEGER PRIMARY KEY, list_id INTEGER NOT NULL);
             CREATE VIRTUAL TABLE words USING fts5(body);
             INSERT INTO lists VALUES (1, 1), (2, 0);
             INSERT INTO cards VALUES (10, 1), (20, 2), (30, 1);
             INSERT INTO words(rowid, body) VALUES (10, 'sun'), (20, 'sun'), (30, 'moon');",
        )
        .unwrap();
    (
        bounded(Database::builder(path).require_fts5(true).open()).unwrap(),
        oracle,
    )
}

#[derive(QueryableByName)]
struct Row {
    #[diesel(sql_type = Integer)]
    id: i32,
}

/// The counter and optional first-read latch do not affect the query's answer.
#[derive(Clone)]
struct Search {
    term: &'static str,
    calls: Arc<AtomicUsize>,
    first: Option<Arc<Mutex<Option<ReadGate>>>>,
}

struct ReadGate {
    captured: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl Search {
    fn new(term: &'static str) -> Self {
        Self {
            term,
            calls: Arc::default(),
            first: None,
        }
    }
}

impl PartialEq for Search {
    fn eq(&self, other: &Self) -> bool {
        self.term == other.term
    }
}
impl Eq for Search {}
impl Hash for Search {
    fn hash<H: Hasher>(&self, state: &mut H) {
        0_u8.hash(state);
    }
}

impl Request for Search {
    type Output = Vec<i32>;
    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let rows = diesel::sql_query(
            "SELECT cards.id FROM cards JOIN lists ON lists.id = cards.list_id
             JOIN words ON words.rowid = cards.id
             WHERE lists.visible = 1 AND words MATCH ? ORDER BY cards.id",
        )
        .bind::<Text, _>(self.term)
        .load::<Row>(conn)?;
        if let Some(gate) = self
            .first
            .as_ref()
            .and_then(|gate| gate.lock().unwrap().take())
        {
            gate.captured.send(()).unwrap();
            gate.resume.recv_timeout(LIMIT).unwrap();
        }
        Ok(rows.into_iter().map(|row| row.id).collect())
    }
}

fn expected(oracle: &Connection, term: &str) -> Vec<i32> {
    oracle
        .prepare(
            "SELECT rowid FROM words WHERE words MATCH ? AND rowid IN (
                 SELECT id FROM cards WHERE list_id IN (SELECT id FROM lists WHERE visible = 1)
             ) ORDER BY rowid",
        )
        .unwrap()
        .query_map([term], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn ready<T>(state: QueryState<T>) -> Arc<T> {
    match state {
        QueryState::Ready(value) => value,
        other => panic!("expected a successful query, got {other:?}"),
    }
}

fn next<T>(lease: &mut Observation<T>) -> Arc<T> {
    ready(bounded(lease.next()).expect("subscription ended early"))
}

fn write(db: &Database, sql: &'static str) {
    bounded(db.write(move |conn| conn.batch_execute(sql))).unwrap();
}

#[test]
fn rolled_back_rows_never_reach_a_latest_subscriber() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("rollback.sqlite"));
    oracle
        .execute_batch(
            "CREATE TABLE pending(list_id REFERENCES lists(id) DEFERRABLE INITIALLY DEFERRED)",
        )
        .unwrap();
    let search = Search::new("sun");
    let mut latest = bounded(db.observe_latest(search.clone())).unwrap();
    let committed = next(&mut latest);
    assert_eq!(*committed, [10]);

    let (entered, parked) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut write = Box::pin(db.write(move |conn| {
        conn.batch_execute("UPDATE lists SET visible = 1 WHERE id = 2")
            .unwrap();
        entered.send(()).unwrap();
        resume.recv_timeout(LIMIT).unwrap();
        Err::<(), _>("reject edit")
    }));
    assert!(
        write
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    parked.recv_timeout(LIMIT).unwrap();
    assert_eq!(expected(&oracle, "sun"), *committed);
    assert_eq!(bounded(db.read(Search::new("sun"))).unwrap(), *committed);
    release.send(()).unwrap();

    assert!(matches!(
        bounded(write),
        Err(rca_sqlite::WriteError::Rejected("reject edit"))
    ));
    // Both statements succeed. The deferred foreign key fails only when SQLite tries to commit.
    let failed_commit = bounded(db.write(|conn| {
        conn.batch_execute(
            "UPDATE lists SET visible = 1 WHERE id = 2;
             INSERT INTO pending VALUES (99)",
        )
        .unwrap();
        Ok::<(), io::Error>(())
    }));
    assert!(matches!(
        failed_commit,
        Err(rca_sqlite::WriteError::Database(error)) if error.kind() == ErrorKind::Constraint
    ));
    assert_eq!(expected(&oracle, "sun"), *committed);
    assert_eq!(bounded(db.read(Search::new("sun"))).unwrap(), *committed);
    assert!(
        pin!(latest.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(search.calls.load(Ordering::Relaxed), 1);
    bounded(db.close()).unwrap();
}

#[test]
fn full_text_search_distinguishes_an_expression_a_phrase_and_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _oracle) = open(&dir.path().join("search.sqlite"));
    assert_eq!(
        bounded(db.read(Search::new("sun OR moon"))).unwrap(),
        [10, 30]
    );
    assert_eq!(
        bounded(db.read(Search::new(r#""sun OR moon""#))).unwrap(),
        Vec::<i32>::new()
    );
    let invalid = bounded(db.read(Search::new(r#""unfinished"#))).unwrap_err();
    assert_eq!(invalid.kind(), ErrorKind::Query);

    write(
        &db,
        r#"UPDATE words SET body = 'sun "OR" moon' WHERE rowid = 30"#,
    );
    let phrase = r#"sun "OR" moon"#;
    let bound = format!(r#""{}""#, phrase.replace('"', "\"\""));
    let hits = bounded(db.read_with(move |conn| {
        Ok(
            diesel::sql_query("SELECT rowid AS id FROM words WHERE words MATCH ?")
                .bind::<Text, _>(bound)
                .load::<Row>(conn)?,
        )
    }))
    .unwrap();
    assert_eq!(hits.into_iter().map(|row| row.id).collect::<Vec<_>>(), [30]);
    bounded(db.close()).unwrap();
}

#[test]
fn passive_reads_keep_the_last_answer_during_someone_elses_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("manual.sqlite"));
    let gate = Arc::new(Mutex::new(None));
    let mut search = Search::new("sun");
    search.first = Some(Arc::clone(&gate));
    let calls = Arc::clone(&search.calls);
    let active = bounded(db.observe(search.clone())).unwrap();
    let mut passive = bounded(db.observe_latest(search)).unwrap();
    let before = next(&mut passive);
    assert_eq!(*before, expected(&oracle, "sun"));
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let (captured, started) = mpsc::channel();
    let (finish, resume) = mpsc::channel();
    *gate.lock().unwrap() = Some(ReadGate { captured, resume });
    thread::scope(|scope| {
        let refresh = scope.spawn(|| bounded(active.refresh()));
        started.recv_timeout(LIMIT).unwrap();
        assert_eq!(ready(passive.snapshot()), before);
        assert_eq!(ready(active.snapshot()), before);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        finish.send(()).unwrap();
        assert_eq!(ready(refresh.join().unwrap()), before);
    });
    assert_eq!(next(&mut passive), before);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    bounded(db.close()).unwrap();
}

#[test]
fn both_policies_share_one_query_but_advance_and_cancel_independently() {
    for keep_latest in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, oracle) = open(&dir.path().join("cards.sqlite"));
        let gate = Arc::new(Mutex::new(None));
        let mut query = Search::new("sun");
        query.first = Some(Arc::clone(&gate));
        let (mut distinct, mut latest) = if keep_latest {
            let first = bounded(db.observe(query.clone())).unwrap();
            (first, bounded(db.observe_latest(query.clone())).unwrap())
        } else {
            let first = bounded(db.observe_latest(query.clone())).unwrap();
            (bounded(db.observe(query.clone())).unwrap(), first)
        };
        let original = next(&mut distinct);
        assert!(Arc::ptr_eq(&original, &next(&mut latest)));
        assert_eq!(query.calls.load(Ordering::Relaxed), 1);
        assert_eq!(*ready(bounded(latest.refresh())), expected(&oracle, "sun"));
        assert_eq!(query.calls.load(Ordering::Relaxed), 2);
        assert!(
            pin!(distinct.next())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let (captured, started) = mpsc::channel();
        let mut release = keep_latest.then(|| {
            let (finish, resume) = mpsc::channel();
            *gate.lock().unwrap() = Some(ReadGate { captured, resume });
            finish
        });
        let mut survivor = if keep_latest {
            drop(distinct);
            latest
        } else {
            assert_eq!(*next(&mut latest), [10]);
            drop(latest);
            distinct
        };
        let mut previous = original.to_vec();
        // Change one input per commit; a signal from the join must not hide a missed FTS change.
        for sql in [
            "UPDATE lists SET visible = 1 WHERE id = 2",
            "UPDATE words SET body = 'sun' WHERE rowid = 30",
            "UPDATE lists SET visible = 0 WHERE id = 2",
            "UPDATE words SET body = 'moon' WHERE rowid = 10",
        ] {
            write(&db, sql);
            let current = expected(&oracle, "sun");
            assert_ne!(current, previous);
            bounded(async {
                loop {
                    let rows = ready(survivor.next().await.expect("subscription ended early"));
                    if *rows == current {
                        break;
                    }
                    assert!(keep_latest, "distinct published unexpected rows: {rows:?}");
                    assert_eq!(*rows, previous, "latest published an unexpected answer");
                    // The first changed answer cannot publish until the equal refresh is read.
                    if let Some(finish) = release.take() {
                        finish.send(()).unwrap();
                    }
                }
            });
            previous = current;
        }
        if keep_latest {
            assert!(release.is_none());
            started.try_recv().expect("the changed query must run");
        }
        assert_eq!(*original, [10]);
        bounded(db.close()).unwrap();
        assert!(
            matches!(bounded(survivor.next()), Some(QueryState::Closed(None, Some(last))) if *last == [30])
        );
        assert!(bounded(survivor.next()).is_none());
    }
}

#[test]
fn colliding_keys_and_equal_requests_on_different_files_keep_their_own_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (a, _) = open(&dir.path().join("a.sqlite"));
    let (b, _) = open(&dir.path().join("b.sqlite"));
    write(&b, "UPDATE lists SET visible = 1 WHERE id = 2");
    let sun = Search::new("sun");
    let mut first = bounded(a.observe(sun.clone())).unwrap();
    let mut collision = bounded(a.observe(Search::new("moon"))).unwrap();
    let mut other_file = bounded(b.observe(sun)).unwrap();
    assert_eq!(*next(&mut first), [10]);
    assert_eq!(*next(&mut collision), [30]);
    assert_eq!(*next(&mut other_file), [10, 20]);
    bounded(a.close()).unwrap();
    write(&b, "UPDATE words SET body = 'moon' WHERE rowid = 10");
    assert_eq!(*next(&mut other_file), [20]);
    bounded(b.close()).unwrap();
}

#[test]
fn latest_accepts_an_answer_without_equality_and_coalesces_unread_results() {
    struct Page(Vec<i32>);
    #[derive(PartialEq, Eq, Hash)]
    struct Pages(Search);
    impl Request for Pages {
        type Output = Page;
        fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Page> {
            self.0.fetch(conn).map(Page)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("cards.sqlite"));
    let mut pages = bounded(db.observe_latest(Pages(Search::new("sun")))).unwrap();
    let original = ready(pages.snapshot());
    write(&db, "UPDATE lists SET visible = 1 WHERE id = 2");
    assert_eq!(ready(bounded(pages.refresh())).0, [10, 20]);
    write(&db, "UPDATE words SET body = 'moon' WHERE rowid = 10");
    assert_eq!(ready(bounded(pages.refresh())).0, [20]);
    assert_eq!(next(&mut pages).0, [20]);
    assert_eq!(original.0, [10]);
    bounded(db.close()).unwrap();
}

#[derive(Eq, Hash, PartialEq)]
struct Visible;

impl Request for Visible {
    type Output = i32;
    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        let row = diesel::sql_query("SELECT visible AS id FROM lists WHERE id = 1")
            .get_result::<Row>(conn)?;
        if row.id < 0 {
            return Err(ReadError::application(io::Error::other(format!(
                "invalid visibility {}",
                row.id
            ))));
        }
        Ok(row.id)
    }
}

#[test]
fn application_rejections_keep_the_last_good_answer_until_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir.path().join("cards.sqlite"));
    let mut leases = [
        bounded(db.observe(Visible)).unwrap(),
        bounded(db.observe_latest(Visible)).unwrap(),
    ];
    let good = next(&mut leases[0]);
    assert_eq!(*good, 1);
    assert!(Arc::ptr_eq(&good, &next(&mut leases[1])));

    let rejection = |state| {
        let QueryState::Failed(error, Some(stale)) = state else {
            panic!("expected a failed query retaining the prior answer");
        };
        assert!(Arc::ptr_eq(&good, &stale));
        assert_eq!(error.kind(), ErrorKind::Application);
        error.source().unwrap().to_string()
    };
    write(&db, "UPDATE lists SET visible = -1 WHERE id = 1");
    for lease in &mut leases {
        assert_eq!(
            rejection(bounded(lease.next()).unwrap()),
            "invalid visibility -1"
        );
    }

    for (sql, previous, expected_error) in [
        (
            "UPDATE lists SET visible = -2 WHERE id = 1",
            "invalid visibility -1",
            Some("invalid visibility -2"),
        ),
        (
            "UPDATE lists SET visible = 1 WHERE id = 1",
            "invalid visibility -2",
            None,
        ),
    ] {
        // Neither subscriber has consumed this repeat. Keep the reader parked
        // until both have observed it after the next write's acknowledgement.
        assert_eq!(rejection(bounded(leases[0].refresh())), previous);
        let (arrived, entered) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let mut parked = pin!(db.read_with(move |_| {
            arrived.send(()).unwrap();
            resume.recv_timeout(LIMIT).unwrap();
            Ok(())
        }));
        assert!(
            parked
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        entered.recv_timeout(LIMIT).unwrap();
        write(&db, sql);
        bounded(async {
            for lease in &mut leases {
                assert_eq!(rejection(lease.next().await.unwrap()), previous);
            }
            release.send(()).unwrap();
            parked.await.unwrap();
            // Each cursor sampled its latest publication while the sole reader
            // was parked. Its next evaluation must see the committed value.
            for lease in &mut leases {
                let state = lease.next().await.unwrap();
                match expected_error {
                    Some(reason) => assert_eq!(rejection(state), reason),
                    None => assert_eq!(*ready(state), 1),
                }
            }
        });
    }
    bounded(db.close()).unwrap();
}

const EXTERNAL_CASE: &str =
    "external_commits_during_registration_and_after_idle_delivery_are_not_lost";
const CHILD_DB: &str = "RCA_SQLITE_LIVE_TEST_CHILD_DATABASE";
const TOGGLE: &str = "UPDATE lists SET visible = 1 - visible WHERE id = 2";

/// Runs only the writer branch of the same test binary, using bundled SQLite.
fn external_commit(path: &Path) {
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", EXTERNAL_CASE])
        .env(CHILD_DB, path)
        .spawn()
        .unwrap();
    let end = Instant::now() + LIMIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "external writer failed: {status}");
            return;
        }
        if Instant::now() >= end {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("external writer stalled");
        }
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn external_commits_during_registration_and_after_idle_delivery_are_not_lost() {
    if let Some(path) = env::var_os(CHILD_DB) {
        let writer =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
        assert_eq!(writer.execute(TOGGLE, []).unwrap(), 1);
        return;
    }
    registration_race(true);
}

#[test]
fn managed_commit_while_the_initial_snapshot_is_parked_is_not_lost() {
    registration_race(false);
}

fn registration_race(external: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cards.sqlite");
    let (db, oracle) = open(&path);
    let (captured, snapshot_read) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut query = Search::new("sun");
    query.first = Some(Arc::new(Mutex::new(Some(ReadGate { captured, resume }))));
    let reader = db.clone();
    let registration = thread::spawn(move || bounded(reader.observe(query)).unwrap());

    snapshot_read.recv_timeout(LIMIT).unwrap();
    let toggle = || {
        if external {
            external_commit(&path);
        } else {
            write(&db, TOGGLE);
        }
    };
    toggle();
    assert_eq!(expected(&oracle, "sun"), [10, 20]);
    release.send(()).unwrap();

    let mut lease = registration.join().unwrap();
    let mut rows = next(&mut lease);
    if *rows == [10] {
        rows = next(&mut lease);
    }
    assert_eq!(*rows, [10, 20]);

    // No fresh read, refresh, or local write assists the second external commit.
    toggle();
    assert_eq!(*next(&mut lease), expected(&oracle, "sun"));
    assert_eq!(*ready(lease.snapshot()), [10]);
    bounded(db.close()).unwrap();
}
