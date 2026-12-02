//! Drives a real writer's already-ready reply through the reader's finite pass.

use std::sync::mpsc;
use std::time::Duration;

use diesel::prelude::*;
use futures_executor::block_on;
use rusqlite::{Connection, OpenFlags};

use crate::changes::Changes;
use crate::{Database, QueryState, by_key};

diesel::table! { main.docs(id) { id -> BigInt, body -> Binary, } }

#[test]
fn receipt_before_probe_reply_cannot_hide_a_second_managed_update() {
    let (done, answer) = mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        run();
        let _ = done.send(());
    });
    match answer.recv_timeout(Duration::from_secs(25)) {
        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("two managed updates failed to converge"),
    }
}

fn track_writer(slot: crate::WriterPolicySlot<'_>) {
    slot.track_statements();
}

fn setup() -> (tempfile::TempDir, Connection, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("managed.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE docs(id INTEGER PRIMARY KEY,body BLOB NOT NULL);
         INSERT INTO docs VALUES(7,X'00FF'),(8,X'FF80');",
        )
        .unwrap();
    let oracle = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let db = block_on(
        Database::builder(&path)
            .install_writer_policy(track_writer)
            .install_reader_policy(|slot| {
                let _ = slot.install_transparent();
            })
            .open(),
    )
    .unwrap();
    (dir, oracle, db)
}

fn run() {
    const FIRST: &[u8] = &[0x80, 0x00, 0xff, 0x08];
    const SECOND: &[u8] = &[0xff, 0x00, 0x80, 0x07];
    let (_dir, oracle, db) = setup();
    let mut y = block_on(db.observe(by_key(docs::body, 7))).unwrap();
    let mut x = block_on(db.observe(by_key(docs::body, 8))).unwrap();
    assert!(
        matches!(block_on(y.next()), Some(QueryState::Ready(v)) if v.as_deref() == Some(&[0,255][..]))
    );
    assert!(
        matches!(block_on(x.next()), Some(QueryState::Ready(v)) if v.as_deref() == Some(&[255,128][..]))
    );
    let workers = db.workers.clone();
    let (step, steps) = mpsc::sync_channel(0);
    let (ack, acks) = mpsc::sync_channel(0);
    let limit = Duration::from_secs(5);

    // This internal driver owns the reader turn, not an application callback.
    // The caller submits each write and waits for the writer's reply. Neither
    // worker submits a job to its own lane or borrows the other's database handle.
    let run = std::thread::spawn(move || {
        block_on(workers.clone().reader_job(move |reader, registry| {
            step.send(8).unwrap();
            acks.recv_timeout(limit).unwrap();
            let first = workers.take_test_changes();
            assert!(matches!(&first, Changes::PendingUpdate { table, id: 8, .. } if table == "docs"));
            registry.invalidate_changes(first);
            step.send(7).unwrap();
            acks.recv_timeout(limit).unwrap();
            // X was consumed; Y is committed and its notification remains queued.
            registry.sample(reader);
            let pending = registry
                .monitor
                .pending
                .as_mut()
                .expect("real tracked writer probe");
            // Relay the actual response without inventing a version. This makes
            // the normally scheduler-dependent ready branch deterministic.
            let response = pending.reply.recv_timeout(limit).unwrap();
            assert!(response.is_some());
            let (send, ready) = mpsc::sync_channel(1);
            send.send(response).unwrap();
            pending.reply = ready;
            let now = pending.deadline.checked_sub(super::super::PROBE_DEADLINE).unwrap();
            // Same sequence as the service loop: claim queued receipts before a
            // new turn, but not in the middle of the active one.
            let _ = registry.maintain(reader, now)?;
            let passed_key = registry.pass.as_ref().is_some_and(|(last, _, _)| *last > 0);
            if !passed_key {
                let second = workers.take_test_changes();
                assert!(
                    matches!(&second, Changes::PendingUpdate { table, id: 7, .. } if table == "docs")
                );
                registry.invalidate_changes(second);
                let _ = registry.maintain(reader, now)?;
            }
            assert!(registry.pass.as_ref().is_some_and(|(last, _, _)| *last > 0));
            let at_cut = y.snapshot();
            Ok((y, x, at_cut))
        }))
    });
    let stored = |key| {
        oracle
            .query_row("SELECT body FROM main.docs WHERE id=?1", [key], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .unwrap()
    };
    for (key, bytes) in [(8_i64, FIRST), (7_i64, SECOND)] {
        assert_eq!(steps.recv_timeout(limit).unwrap(), key);
        assert_eq!(
            block_on(db.execute_statement(
                diesel::update(docs::table.find(key)).set(docs::body.eq(bytes))
            ))
            .unwrap(),
            1
        );
        assert_eq!(stored(key), bytes);
        // The first acknowledgement must not change the other row.
        if key == 8 {
            assert_eq!(stored(7), [0, 255]);
        }
        ack.send(()).unwrap();
    }
    let (mut y, mut x, at_cut) = run.join().unwrap().unwrap();
    assert!(
        matches!(&at_cut, QueryState::Ready(v) if v.as_deref() == Some(SECOND)),
        "stale second key at first completed per-key refresh: {at_cut:?}"
    );
    assert!(
        matches!(block_on(y.next()), Some(QueryState::Ready(v)) if v.as_deref() == Some(SECOND))
    );
    assert!(
        matches!(block_on(x.next()), Some(QueryState::Ready(v)) if v.as_deref() == Some(FIRST))
    );
    assert_eq!(stored(7), SECOND);
    assert_eq!(stored(8), FIRST);
    block_on(db.close()).unwrap();
}
