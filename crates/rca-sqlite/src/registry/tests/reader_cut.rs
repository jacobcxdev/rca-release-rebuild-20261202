//! Exercises selective refresh boundaries on the owner's real writer and reader.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use diesel::prelude::*;
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision, SqliteLimit};
use futures_executor::block_on;

use super::super::{PROBE_DEADLINE, Registry};
use crate::changes::Changes;
use crate::workers::Workers;
use crate::{Database, QueryState, ReadResult, by_key};

diesel::table! { main.records_for_each_customer(id) { id -> BigInt, score -> BigInt, } }
use records_for_each_customer as records;

diesel::table! { main.left_scores(id) { id -> BigInt, score -> BigInt, } }
diesel::table! { main.right_scores(id) { id -> BigInt, score -> BigInt, } }

mod varying_region;

mod unqualified {
    diesel::table! { records_for_each_customer(id) { id -> BigInt, score -> BigInt, } }
}

const TIMEOUT: Duration = Duration::from_secs(5);

struct Driver {
    workers: Workers,
    writes: mpsc::Sender<(ScoreTable, i64, i64)>,
    replies: mpsc::Receiver<()>,
}

#[derive(Clone, Copy)]
enum ScoreTable {
    Records,
    Left,
    Right,
}

impl Driver {
    fn write(&self, id: i64, score: i64) -> Changes {
        self.write_to(ScoreTable::Records, id, score)
    }

    fn write_to(&self, table: ScoreTable, id: i64, score: i64) -> Changes {
        self.writes.send((table, id, score)).unwrap();
        self.replies.recv_timeout(TIMEOUT).unwrap();
        let change = self.workers.take_test_changes();
        assert!(matches!(&change, Changes::PendingUpdate { id: row, .. } if *row == id));
        change
    }

    fn sample(&self, conn: &mut SqliteConnection, registry: &mut Registry, id: i64, score: i64) {
        registry.invalidate_changes(self.write(id, score));
        registry.sample(conn);
    }
}

fn with_reader(
    run: impl FnOnce(&mut SqliteConnection, &mut Registry, Driver) -> ReadResult<()> + Send + 'static,
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cuts.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE records_for_each_customer(id INTEGER PRIMARY KEY, score INTEGER NOT NULL);
             INSERT INTO records_for_each_customer VALUES (1, 10), (2, 20), (3, 30);
             CREATE TABLE left_scores(id INTEGER PRIMARY KEY, score INTEGER NOT NULL);
             CREATE TABLE right_scores(id INTEGER PRIMARY KEY, score INTEGER NOT NULL);
             INSERT INTO left_scores VALUES (1, 0);
             INSERT INTO right_scores VALUES (1, 0);",
        )
        .unwrap();
    let db = block_on(Database::builder(path).track_keyed_updates().open()).unwrap();
    let (requests, incoming) = mpsc::channel();
    let (sent, replies) = mpsc::channel();
    std::thread::scope(|threads| {
        let writer = db.clone();
        threads.spawn(move || {
            while let Ok((table, id, score)) = incoming.recv_timeout(TIMEOUT) {
                macro_rules! update {
                    ($t:ident) => {
                        block_on(writer.execute_statement(
                            diesel::update($t::table.find(id)).set($t::score.eq(score)),
                        ))
                        .unwrap()
                    };
                }
                let affected = match table {
                    ScoreTable::Records => update!(records),
                    ScoreTable::Left => update!(left_scores),
                    ScoreTable::Right => update!(right_scores),
                };
                assert_eq!(affected, 1);
                sent.send(()).unwrap();
            }
        });
        let driver = Driver {
            workers: db.workers.clone(),
            writes: requests,
            replies,
        };
        block_on(
            db.workers
                .reader_job(move |conn, registry| run(conn, registry, driver)),
        )
        .unwrap();
    });
    block_on(db.close()).unwrap();
}

/// Delivers the real writer response at a controlled instant before the probe deadline.
fn confirm(registry: &mut Registry) -> Instant {
    let probe = registry.monitor.pending.as_mut().unwrap();
    let version = probe.reply.recv_timeout(TIMEOUT).unwrap().unwrap();
    let (send, reply) = mpsc::channel();
    send.send(Some(version)).unwrap();
    probe.reply = reply;
    let now = probe.deadline.checked_sub(PROBE_DEADLINE).unwrap();
    assert!(registry.poll_confirmation(now));
    now
}

#[test]
fn unqualified_and_latest_subscribers_stop_the_silent_prefix() {
    with_reader(|conn, registry, driver| {
        let mut watch =
            |request| registry.register(conn, request, Some(PartialEq::eq), driver.workers.clone());
        let (stable, first) = watch(by_key(records::score, 1))?;
        let (changed, second) = watch(by_key(unqualified::records_for_each_customer::score, 2))?;
        let (_, third) = watch(by_key(records::score, 3))?;
        let (_, _last) = watch(by_key(records::score, 2))?;
        let (mut latest, joined) = registry.register(
            conn,
            by_key(records::score, 3),
            None,
            driver.workers.clone(),
        )?;
        assert_eq!(joined.id, third.id);
        assert!(matches!(block_on(latest.next()), Some(QueryState::Ready(v)) if *v == Some(30)));

        driver.sample(conn, registry, 2, 27);
        let now = confirm(registry);
        for key in [first.id, second.id, third.id] {
            registry.maintain(conn, now)?;
            assert_eq!(registry.pass.as_ref().unwrap().0, key);
        }
        assert!(matches!(stable.snapshot(), QueryState::Ready(v) if *v == Some(10)));
        assert!(matches!(changed.snapshot(), QueryState::Ready(v) if *v == Some(27)));
        assert!(
            matches!(latest.snapshot_since(Some(0)), Some((_, QueryState::Ready(v))) if *v == Some(30))
        );
        Ok(())
    });
}

#[test]
fn revoking_the_installed_receipt_starts_a_broad_pass_without_a_writer_probe() {
    with_reader(|conn, registry, driver| {
        let (value, lease) = registry.register(
            conn,
            by_key(records::score, 1),
            Some(PartialEq::eq),
            driver.workers.clone(),
        )?;
        let receipt = registry.policy.as_ref().unwrap().clone();
        driver.sample(conn, registry, 1, 41);
        let now = confirm(registry);
        registry.maintain(conn, now)?;
        registry.maintain(conn, now)?;
        assert!(registry.pass.is_none());
        assert!(matches!(value.snapshot(), QueryState::Ready(v) if *v == Some(41)));

        // The host revokes its clone; the registry still owns the same installed receipt.
        receipt.revoke();
        assert!(!registry.policy.as_ref().unwrap().active());
        driver.sample(conn, registry, 1, 52);
        assert!(registry.monitor.pending.is_none());
        assert_eq!(registry.pass, Some((0, lease.id, Changes::All)));
        registry.maintain(conn, Instant::now())?;
        assert!(matches!(value.snapshot(), QueryState::Ready(v) if *v == Some(52)));
        Ok(())
    });
}

#[test]
fn a_second_sample_or_a_departed_last_subscriber_cannot_confirm_a_cut() {
    with_reader(|conn, registry, driver| {
        let (value, lease) = registry.register(
            conn,
            by_key(records::score, 1),
            Some(PartialEq::eq),
            driver.workers.clone(),
        )?;
        driver.sample(conn, registry, 1, 41);
        assert!(registry.monitor.pending.is_some());
        driver.sample(conn, registry, 1, 52);
        assert!(registry.monitor.pending.is_none());
        assert_eq!(registry.epoch.get(), None);
        registry.maintain(conn, Instant::now())?;
        assert!(matches!(value.snapshot(), QueryState::Ready(v) if *v == Some(52)));

        // The final lease can drop after the retirement check but before the monitor samples.
        drop(lease);
        driver.sample(conn, registry, 1, 63);
        assert!(registry.monitor.pending.is_none());
        registry.maintain(conn, Instant::now())?;
        assert!(registry.entries.is_empty());
        Ok(())
    });
}

#[test]
fn opaque_registration_revokes_the_receipt_and_monitor_recovery_reads_all_rows() {
    with_reader(|conn, registry, driver| {
        let receipt = registry.policy.as_ref().unwrap().clone();
        let (score, _interest) = registry.register(
            conn,
            by_key(records::score, 1),
            Some(PartialEq::eq),
            driver.workers.clone(),
        )?;
        let (_opaque, _other) =
            registry.register(conn, super::Value(9), None, driver.workers.clone())?;
        assert!(!receipt.active());
        conn.on_authorize(|action| match action {
            AuthorizerContext::Pragma(p) if p.name == Some("data_version") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        registry.sample(conn);
        assert!(matches!(score.snapshot(), QueryState::Failed(_, Some(v)) if *v == Some(10)));
        conn.on_authorize(|_| AuthorizerDecision::Allow);
        for new_score in [61, 62] {
            driver.sample(conn, registry, 1, new_score);
            assert!(registry.monitor.pending.is_none());
            let now = Instant::now();
            for _ in 0..=registry.entries.len() {
                registry.maintain(conn, now)?;
            }
            assert!(registry.pass.is_none());
            assert!(matches!(score.snapshot(), QueryState::Ready(v) if *v == Some(new_score)));
        }
        Ok(())
    });
}

fn tracked_score() -> (
    super::Harness,
    crate::delivery::Cursor<Option<i64>>,
    std::sync::Arc<super::Interest>,
) {
    let mut h = super::Harness::new();
    h.writer.execute_batch(
        "CREATE TABLE records_for_each_customer(id INTEGER PRIMARY KEY, score INTEGER NOT NULL);
         INSERT INTO records_for_each_customer VALUES (1, 10)",
    ).unwrap();
    let mut policy = None;
    let _ = crate::ReaderPolicySlot {
        conn: &mut h.reader,
        installed: &mut policy,
    }
    .install_transparent();
    h.registry = Registry::with_policy(policy);
    let (score, lease) = h
        .registry
        .register(
            &mut h.reader,
            by_key(records::score, 1),
            Some(PartialEq::eq),
            h.owner.workers.clone(),
        )
        .unwrap();
    (h, score, lease)
}

#[test]
fn a_lost_tracked_snapshot_stops_the_reader_without_publishing_or_retrying() {
    let (mut h, score, lease) = tracked_score();
    assert!(h.registry.policy.as_ref().unwrap().active());
    assert!(
        h.registry.entries[&lease.id]
            .live
            .silent_for("records_for_each_customer", 2)
    );
    let (revision, state) = score.snapshot_since(None).unwrap();
    assert!(matches!(state, QueryState::Ready(v) if *v == Some(10)));
    h.writer
        .execute(
            "UPDATE records_for_each_customer SET score=73 WHERE id=1",
            [],
        )
        .unwrap();

    // BEGIN fits; the main schema pin and its ROLLBACK do not. The installed
    // authoriser stays in place: this is a failed tracked read, not a policy hand-off.
    h.reader.set_limit(SqliteLimit::SqlLength, 5).unwrap();
    let lost = h.registry.refresh(&mut h.reader, lease.id).unwrap_err();
    assert_eq!(lost.operation(), crate::Operation::Read);
    assert_eq!(lost.kind(), crate::ErrorKind::WorkerLost);
    assert!(lost.rollback_error().is_some());
    assert!(h.registry.retries.is_empty());
    assert!(score.snapshot_since(Some(revision)).is_none());

    h.registry.close(Some(&lost)).unwrap();
    assert!(
        matches!(score.snapshot(), QueryState::Closed(Some(error), Some(v))
        if error.kind() == crate::ErrorKind::WorkerLost && *v == Some(10))
    );
}

#[test]
fn a_contended_reader_cannot_supply_a_silent_answer_before_its_retry_succeeds() {
    let (mut h, score, lease) = tracked_score();
    let table = "records_for_each_customer";
    assert!(h.registry.entries[&lease.id].live.silent_for(table, 2));
    h.writer
        .execute_batch("BEGIN EXCLUSIVE; UPDATE records_for_each_customer SET score=73")
        .unwrap();
    h.registry.refresh(&mut h.reader, lease.id).unwrap();
    assert!(
        matches!(score.snapshot(), QueryState::Failed(error, Some(v))
        if error.kind() == crate::ErrorKind::Contention && *v == Some(10))
    );
    let entry = &h.registry.entries[&lease.id];
    let retry = entry.retry_at.unwrap();
    assert!(!entry.live.silent_for(table, 2));

    h.writer.execute_batch("COMMIT").unwrap();
    h.maintain(retry).unwrap();
    assert!(matches!(score.snapshot(), QueryState::Ready(v) if *v == Some(73)));
    let entry = &h.registry.entries[&lease.id];
    assert!(entry.retry_at.is_none());
    assert!(entry.live.silent_for(table, 2));
}

#[test]
fn failure_to_pin_or_resolve_an_unqualified_name_keeps_the_last_good_answer() {
    for limit in [12, 40] {
        with_reader(move |conn, registry, driver| {
            let (score, interest) = registry.register(
                conn,
                by_key(unqualified::records_for_each_customer::score, 1),
                Some(PartialEq::eq),
                driver.workers.clone(),
            )?;
            driver.sample(conn, registry, 2, 81);
            let now = confirm(registry);
            // BEGIN and ROLLBACK fit both limits. Only the second permits the main schema pin.
            // Neither permits the TEMP name check or the full scalar SELECT.
            let old = conn.set_limit(SqliteLimit::SqlLength, limit).unwrap();
            registry.maintain(conn, now)?;
            assert!(matches!(score.snapshot(), QueryState::Failed(_, Some(v)) if *v == Some(10)));
            assert_eq!(registry.epoch.get(), None);
            conn.set_limit(SqliteLimit::SqlLength, old).unwrap();
            registry.refresh(conn, interest.id)?;
            assert!(matches!(score.snapshot(), QueryState::Ready(v) if *v == Some(10)));
            Ok(())
        });
    }
}
