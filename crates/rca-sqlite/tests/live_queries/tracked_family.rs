//! Follows a stored choice across tables without exposing a database connection.

use diesel::prelude::*;
use rca_sqlite::{Database, ErrorKind, QueryFamily, by_key};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::{bounded, next};

diesel::table! { main.chooser(id) { id -> BigInt, source -> BigInt, } }
diesel::table! { main.local_counts(id) { id -> BigInt, value -> BigInt, } }
diesel::table! { main.remote_counts(id) { id -> BigInt, value -> BigInt, } }

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("choices.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE chooser(id INTEGER PRIMARY KEY, source INTEGER NOT NULL);
             CREATE TABLE local_counts(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
             CREATE TABLE remote_counts(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
             INSERT INTO chooser VALUES (1, 0);
             INSERT INTO local_counts VALUES (1, 0);
             INSERT INTO remote_counts VALUES (1, 2);",
        )
        .unwrap();
    let db = bounded(Database::builder(&path).track_keyed_updates().open()).unwrap();
    (dir, db)
}

#[test]
fn a_live_family_switches_its_input_table_after_a_commit() {
    let (_dir, db) = open();
    let counts = QueryFamily::tracked(|id: &i64, reader| {
        let source: i64 = reader.one(chooser::table.find(*id).select(chooser::source))?;
        let values: Vec<i64> = if source == 0 {
            reader.load(local_counts::table.select(local_counts::value))?
        } else {
            reader.load(remote_counts::table.select(remote_counts::value))?
        };
        Ok(values.into_iter().sum::<i64>())
    });
    assert_eq!(bounded(db.read(counts.bind(1))).unwrap(), 0);
    let mut result = bounded(db.observe(counts.bind(1))).unwrap();
    let mut marker = bounded(db.observe_latest(by_key(chooser::id, 1))).unwrap();
    assert_eq!(*next(&mut result), 0);
    assert_eq!(*next(&mut marker), Some(1));

    bounded(db.execute_statement(
        diesel::update(local_counts::table.find(1)).set(local_counts::value.eq(1)),
    ))
    .unwrap();
    assert_eq!(*next(&mut result), 1);
    assert_eq!(*next(&mut marker), Some(1));
    bounded(
        db.execute_statement(diesel::update(chooser::table.find(1)).set(chooser::source.eq(1))),
    )
    .unwrap();
    assert_eq!(*next(&mut result), 2);
    assert_eq!(*next(&mut marker), Some(1));

    bounded(db.execute_statement(
        diesel::update(local_counts::table.find(1)).set(local_counts::value.eq(10)),
    ))
    .unwrap();
    assert_eq!(*next(&mut marker), Some(1));
    assert_eq!(bounded(db.read(counts.bind(1))).unwrap(), 2);
    bounded(db.execute_statement(
        diesel::update(remote_counts::table.find(1)).set(remote_counts::value.eq(3)),
    ))
    .unwrap();
    assert_eq!(*next(&mut result), 3);
    bounded(db.close()).unwrap();
}

#[test]
fn a_later_known_select_cannot_hide_a_caught_error() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);

    let (_dir, db) = open();
    let current = QueryFamily::tracked(|(), reader| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        let error = reader
            .one::<i64>(chooser::table.find(9).select(chooser::source))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        reader.one::<i64>(local_counts::table.find(1).select(local_counts::value))
    });
    let mut answer = bounded(db.observe(current.bind(()))).unwrap();
    let mut marker = bounded(db.observe_latest(by_key(chooser::id, 1))).unwrap();
    assert_eq!(*next(&mut answer), 0);
    assert_eq!(*next(&mut marker), Some(1));
    let before = CALLS.load(Ordering::Relaxed);
    bounded(db.execute_statement(
        diesel::update(remote_counts::table.find(1)).set(remote_counts::value.eq(99)),
    ))
    .unwrap();
    assert_eq!(*next(&mut marker), Some(1));
    assert!(CALLS.load(Ordering::Relaxed) > before);
    bounded(db.close()).unwrap();
}
