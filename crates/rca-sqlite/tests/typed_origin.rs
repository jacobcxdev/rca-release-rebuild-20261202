//! Checks two ordinary typed subscriptions at the first read after a key migration.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use diesel::connection::{InstrumentationEvent, set_default_instrumentation};
use diesel::prelude::*;
use rca_sqlite::{Database, Observation, QueryState, by_key};
use rusqlite::{Connection, OptionalExtension};

diesel::table! { main.items(id) { id -> BigInt, value -> BigInt, payload -> Binary, } }
diesel::table! { main.signals(id) { id -> BigInt, checkpoint -> BigInt, } }

const LIMIT: Duration = Duration::from_secs(10);
type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);
static MARKER_CUT: Mutex<Option<Gate>> = Mutex::new(None);

fn instrument(event: &InstrumentationEvent<'_>) {
    if std::thread::current().name() != Some("rca-sqlite-reader") {
        return;
    }
    let InstrumentationEvent::FinishQuery {
        query, error: None, ..
    } = event
    else {
        return;
    };
    if MARKER_CUT.lock().unwrap().is_none() {
        return;
    }
    let sql = query
        .to_string()
        .to_ascii_lowercase()
        .replace(['"', '`'], "");
    if sql.starts_with("select target.checkpoint ") {
        let gate = MARKER_CUT.lock().unwrap().take();
        if let Some((entered, parked)) = gate {
            entered.send(()).unwrap();
            parked.recv_timeout(LIMIT).unwrap();
        }
    }
}

async fn next<T>(lease: &mut Observation<T>) -> Arc<T> {
    match lease.next().await {
        Some(QueryState::Ready(value)) => value,
        _ => panic!("expected a committed result"),
    }
}

fn saved<T>(lease: &Observation<T>) -> Arc<T> {
    match lease.snapshot() {
        QueryState::Ready(value) => value,
        _ => panic!("expected a committed snapshot"),
    }
}

mod after_migration {
    diesel::table! { main.items(value) { id -> BigInt, value -> BigInt, payload -> Binary, } }
}

/// Stops the reader at the last registration, after both affected subscriptions.
async fn migrated_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key-change.sqlite");
    let outside = Connection::open(&path).unwrap();
    outside
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER NOT NULL, payload BLOB NOT NULL);
         INSERT INTO items VALUES(3,20,X'01'),(9,30,X'02'),(4,40,X'03');
         CREATE TABLE signals(id INTEGER PRIMARY KEY, checkpoint INTEGER NOT NULL);
         INSERT INTO signals VALUES(1,77);",
        )
        .unwrap();
    let db = Database::builder(&path)
        .track_keyed_updates()
        .open()
        .await
        .unwrap();
    let field = after_migration::items::payload;
    let mut old = db.observe(by_key(field, 20)).await.unwrap();
    let mut replaced = db.observe(by_key(field, 30)).await.unwrap();
    let mut end = db
        .observe_latest(by_key(signals::checkpoint, 1))
        .await
        .unwrap();
    assert_eq!(*next(&mut end).await, Some(77));
    let saved_old = next(&mut old).await;
    let saved_replaced = next(&mut replaced).await;
    assert_eq!(saved_old.as_deref(), Some([1].as_slice()));
    assert_eq!(saved_replaced.as_deref(), Some([2].as_slice()));

    let update = |id: i64, value: i64| {
        db.execute_statement(diesel::update(items::table.find(id)).set(items::value.eq(value)))
    };
    assert_eq!(update(4, 41).await.unwrap(), 1);
    assert_eq!(*next(&mut end).await, Some(77));
    outside.execute_batch(
        "BEGIN IMMEDIATE;
         ALTER TABLE items RENAME TO previous;
         CREATE TABLE items(id INTEGER NOT NULL, value INTEGER PRIMARY KEY ON CONFLICT REPLACE, payload BLOB NOT NULL);
         INSERT INTO items SELECT * FROM previous;
         DROP TABLE previous;
         COMMIT;",
    ).unwrap();
    assert_eq!(*next(&mut end).await, Some(77));
    // One ordinary update lets the monitor acknowledge the new schema.
    // It cannot make the writer's original proof current.
    assert_eq!(update(4, 42).await.unwrap(), 1);
    assert_eq!(*next(&mut end).await, Some(77));

    let (entered, wait) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    *MARKER_CUT.lock().unwrap() = Some((entered, parked));
    assert_eq!(update(3, 30).await.unwrap(), 1);
    wait.recv_timeout(LIMIT).unwrap();
    let old_at_cut = saved(&old);
    let new_at_cut = saved(&replaced);
    resume.send(()).unwrap();
    assert_eq!(*next(&mut end).await, Some(77));
    let lookup = |key| {
        outside
            .query_row("SELECT payload FROM items WHERE value=?1", [key], |row| {
                row.get::<_, Vec<u8>>(0)
            })
            .optional()
            .unwrap()
    };
    assert_eq!(lookup(20_i64), None);
    assert_eq!(lookup(30_i64), Some(vec![1]));
    assert_eq!(old_at_cut.as_ref(), &lookup(20));
    assert_eq!(new_at_cut.as_ref(), &lookup(30));
    assert_eq!(saved_old.as_deref(), Some([1].as_slice()));
    assert_eq!(saved_replaced.as_deref(), Some([2].as_slice()));
    db.close().await.unwrap();
}

#[test]
fn a_migration_can_change_which_row_an_update_replaces() {
    set_default_instrumentation(|| {
        Some(Box::new(|event: InstrumentationEvent<'_>| {
            instrument(&event);
        }))
    })
    .unwrap();
    let (done, wait) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        futures_executor::block_on(migrated_key());
        let _ = done.send(());
    });
    match wait.recv_timeout(Duration::from_secs(30)) {
        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("timed out waiting for the first observation after a key change")
        }
    }
}
