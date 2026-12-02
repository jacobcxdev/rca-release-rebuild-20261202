//! Checks request retirement, retry scheduling, and monitor failure on a real reader.

use std::cell::Cell;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use diesel::{
    Connection, SqliteConnection,
    connection::SimpleConnection,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;

use super::{Interest, Registry};
use crate::delivery::Cursor;
use crate::{Database, ErrorKind, Operation, QueryState, ReadResult, Request};

mod managed_cut;
mod reader_cut;

#[derive(PartialEq, Eq, Hash)]
struct Value(u8);

impl Request for Value {
    type Output = u8;

    fn fetch(&self, _: &mut SqliteConnection) -> ReadResult<u8> {
        Ok(self.0)
    }
}

#[test]
fn terminal_leases_retain_answers_but_not_the_retirement_queue() {
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("retired.sqlite"))
            .create_if_missing(true)
            .open(),
    )
    .unwrap();
    let first = block_on(db.observe(Value(1))).unwrap();
    let last = block_on(db.observe(Value(2))).unwrap();
    let queue = block_on(
        db.workers
            .reader_job(|_, registry| Ok(Arc::downgrade(&registry.retired))),
    )
    .unwrap();
    assert!(queue.upgrade().is_some());

    block_on(db.close()).unwrap();
    drop(first);
    assert!(queue.upgrade().is_none());
    assert!(matches!(last.snapshot(), QueryState::Closed(None, Some(value)) if *value == 2));
}

/// All keys intentionally collide. The optional final lease can drop while hashing
/// a new request, after the reader drained its retirement queue but before lookup.
struct Probe {
    key: u8,
    reads: Arc<AtomicUsize>,
    retire: Cell<Option<Arc<Interest>>>,
}

impl Probe {
    fn new(key: u8, reads: &Arc<AtomicUsize>) -> Self {
        Self {
            key,
            reads: Arc::clone(reads),
            retire: Cell::new(None),
        }
    }
}

impl Hash for Probe {
    fn hash<H: Hasher>(&self, state: &mut H) {
        drop(self.retire.take());
        0u8.hash(state);
    }
}

impl PartialEq for Probe {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for Probe {}

impl Request for Probe {
    type Output = u8;
    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<u8> {
        conn.batch_execute("SELECT id FROM marker")?;
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(self.key)
    }
}

/// Drives the registry directly so the test controls both its native locks and deadlines.
struct Harness {
    registry: Registry,
    reader: SqliteConnection,
    writer: rusqlite::Connection,
    owner: Database,
    _dir: tempfile::TempDir,
}

impl Harness {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locked.sqlite");
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE marker(id INTEGER)")
            .unwrap();
        let mut reader = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        reader.set_busy_timeout(Duration::ZERO);
        let owner = block_on(
            Database::builder(dir.path().join("lease.sqlite"))
                .create_if_missing(true)
                .open(),
        )
        .unwrap();
        Self {
            registry: Registry::default(),
            reader,
            writer,
            owner,
            _dir: dir,
        }
    }

    fn register(&mut self, request: Probe) -> ReadResult<(Cursor<u8>, Arc<Interest>)> {
        self.registry
            .register(&mut self.reader, request, None, self.owner.workers.clone())
    }

    fn maintain(&mut self, now: Instant) -> ReadResult<Option<Instant>> {
        self.registry.maintain(&mut self.reader, now)
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        block_on(self.owner.close()).unwrap();
    }
}

#[test]
fn an_unanswered_writer_probe_leaves_the_reader_available() {
    let mut h = Harness::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let (_, lease) = h.register(Probe::new(1, &runs)).unwrap();
    let (answer, reply) = std::sync::mpsc::channel();
    let now = Instant::now();
    let deadline = now + super::PROBE_DEADLINE;
    let changes = crate::changes::Changes::PendingUpdate {
        table: "marker".into(),
        id: 3,
        origin: 7,
    };
    h.registry.monitor.next = Some(deadline + super::POLL_INTERVAL);
    h.registry.monitor.writer_version = Some(7);
    h.registry.monitor.pending = Some(super::PendingProbe {
        reply,
        deadline,
        changes: changes.clone(),
        epoch: 2,
    });

    // Without a writer reply, maintenance returns the deadline. An explicit
    // refresh can still run and cancels the pending probe.
    assert_eq!(h.maintain(now).unwrap(), Some(deadline));
    h.registry.refresh(&mut h.reader, lease.id).unwrap();
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    assert!(h.registry.monitor.pending.is_none());
    assert!(answer.send(Some(7)).is_err());
    h.registry.poll_confirmation(now);
    assert_eq!(
        h.registry.pass,
        Some((0, lease.id, crate::changes::Changes::All))
    );
    assert_eq!(h.registry.epoch.get(), None);
}

#[test]
fn a_missing_late_or_changed_writer_version_never_narrows_the_pass() {
    for (sample, expired) in [
        (None, false),
        (None, true),
        (Some(Some(7)), true),
        (Some(Some(8)), false),
        (Some(None), false),
    ] {
        let mut registry = Registry::default();
        let (answer, reply) = std::sync::mpsc::channel();
        let now = Instant::now();
        let deadline = now + super::PROBE_DEADLINE;
        registry.monitor.writer_version = Some(7);
        registry.monitor.pending = Some(super::PendingProbe {
            reply,
            deadline,
            epoch: 2,
            changes: crate::changes::Changes::PendingUpdate {
                table: "marker".into(),
                id: 3,
                origin: 7,
            },
        });
        if let Some(version) = sample {
            answer.send(version).unwrap();
        }
        drop(answer);
        registry.poll_confirmation(if expired { deadline } else { now });
        assert_eq!(registry.pass, Some((0, 0, crate::changes::Changes::All)));
        assert!(registry.monitor.pending.is_none());
    }
}

#[test]
fn resynchronising_the_monitor_does_not_revalidate_an_older_writer_origin() {
    use crate::changes::Changes;

    let mut registry = Registry::default();
    registry.monitor.writer_version = Some(7);
    let now = Instant::now();
    for (origin, post_anchor, expected) in [
        // The first outside write advances the writer's version and forces a full pass.
        (7, 8, Changes::All),
        // Although the two monitor samples now match, the old origin is still stale.
        (7, 8, Changes::All),
        // A subsequent operation actually covered by the new origin can qualify.
        (
            8,
            8,
            Changes::ConfirmedUpdate {
                table: "items".into(),
                id: 3,
            },
        ),
        // Even a new origin matching the reply cannot skip a change since the prior cut.
        (9, 9, Changes::All),
    ] {
        let (answer, reply) = std::sync::mpsc::channel();
        registry.monitor.pending = Some(super::PendingProbe {
            reply,
            deadline: now + super::PROBE_DEADLINE,
            epoch: 19,
            changes: Changes::PendingUpdate {
                table: "items".into(),
                id: 3,
                origin,
            },
        });
        answer.send(Some(post_anchor)).unwrap();
        let accepts = registry.poll_confirmation(now);
        assert_eq!(accepts, expected != Changes::All);
        assert_eq!(registry.epoch.take(), accepts.then_some(19));
        assert_eq!(registry.monitor.writer_version, Some(post_anchor));
        assert_eq!(registry.pass.take(), Some((0, 0, expected)));
    }
}

#[test]
fn coalesced_rows_keep_their_origin_and_never_hide_an_unknown_write() {
    use crate::changes::Changes;

    let pending = |table: &str, id, origin| Changes::PendingUpdate {
        table: table.into(),
        id,
        origin,
    };
    let first = pending("items", 3, 7);
    let mut registry = Registry::default();
    registry.invalidate_changes(first.clone());
    registry.invalidate_changes(first.clone());
    registry.invalidate_changes(Changes::None);
    assert_eq!(registry.managed_commit, first);
    registry.invalidate_changes(pending("items", 9, 7));
    registry.invalidate_changes(pending("other", 3, 7));
    let rows = registry.managed_commit.clone().confirmed(7).unwrap();
    for (table, id, disjoint) in [
        ("items", 3, false),
        ("items", 9, false),
        ("other", 3, false),
        ("other", 9, true),
    ] {
        assert_eq!(
            rows.confirmed_disjoint(|name, row| name != table || row != id),
            Some(disjoint)
        );
    }
    for next in [pending("items", 3, 8), Changes::All] {
        registry.managed_commit = first.clone();
        registry.invalidate_changes(next);
        assert_eq!(registry.managed_commit, Changes::All);
    }
}

#[test]
fn a_reader_counter_wrap_or_missing_pin_cannot_revive_a_cut() {
    for interrupted in [Some(0), None] {
        let cut = Cell::new(Some(u32::MAX));
        super::evaluation::continue_cut(&cut, Some(u32::MAX));
        assert_eq!(cut.get(), Some(u32::MAX));
        super::evaluation::continue_cut(&cut, interrupted);
        super::evaluation::continue_cut(&cut, Some(u32::MAX));
        assert_eq!(cut.get(), None);
    }
}

#[test]
fn only_the_first_confirmed_cut_can_supply_a_reader_epoch() {
    let mut registry = Registry::default();
    let now = Instant::now();
    let changes = crate::changes::Changes::PendingUpdate {
        table: "marker".into(),
        id: 3,
        origin: 17,
    };
    registry.monitor.writer_version = Some(17);
    for epoch in [2, 3] {
        let (answer, reply) = std::sync::mpsc::channel();
        registry.monitor.pending = Some(super::PendingProbe {
            reply,
            deadline: now + super::PROBE_DEADLINE,
            changes: changes.clone(),
            epoch,
        });
        answer.send(Some(17)).unwrap();
        registry.poll_confirmation(now);
        if epoch == 2 {
            assert_eq!(registry.epoch.get(), Some(2));
            assert_eq!(
                registry.pass,
                Some((
                    0,
                    0,
                    crate::changes::Changes::ConfirmedUpdate {
                        table: "marker".into(),
                        id: 3,
                    }
                ))
            );
        }
    }
    assert_eq!(registry.epoch.get(), None);
    assert_eq!(registry.another_pass, crate::changes::Changes::All);
}

#[test]
fn a_final_drop_during_key_lookup_cannot_reattach_to_the_retired_generation() {
    let mut h = Harness::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let (old, interest) = h.register(Probe::new(5, &runs)).unwrap();
    let old_id = interest.id;
    let incoming = Probe::new(5, &runs);
    incoming.retire.set(Some(interest));
    let (replacement, current) = h.register(incoming).unwrap();
    assert_ne!(current.id, old_id);
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    let old_row = old.snapshot().last_good().cloned().unwrap();
    assert!(!Arc::ptr_eq(
        &old_row,
        replacement.snapshot().last_good().unwrap()
    ));

    h.registry.reap();
    assert!(!h.registry.entries.contains_key(&old_id));
    h.registry.refresh(&mut h.reader, old_id).unwrap();
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    let (joined, interest) = h.register(Probe::new(5, &runs)).unwrap();
    assert_eq!(interest.id, current.id);
    assert!(Arc::ptr_eq(
        joined.snapshot().last_good().unwrap(),
        replacement.snapshot().last_good().unwrap()
    ));
}

#[test]
fn cancelling_colliding_keys_keeps_the_survivor_until_its_final_lease_drops() {
    let mut h = Harness::new();
    let first_reads = Arc::new(AtomicUsize::new(0));
    let survivor_reads = Arc::new(AtomicUsize::new(0));
    let first = h.register(Probe::new(1, &first_reads)).unwrap();
    let (cursor, interest) = h.register(Probe::new(2, &survivor_reads)).unwrap();
    let bucket = h.registry.entries[&interest.id].bucket;
    assert_eq!(h.registry.buckets[&bucket], [first.1.id, interest.id]);

    drop(first);
    h.registry.invalidate();
    h.maintain(Instant::now()).unwrap();
    assert_eq!(first_reads.load(Ordering::Relaxed), 1);
    assert_eq!(survivor_reads.load(Ordering::Relaxed), 2);
    assert_eq!(h.registry.buckets[&bucket], [interest.id]);
    assert!(matches!(cursor.snapshot(), QueryState::Ready(value) if *value == 2));

    drop((cursor, interest));
    assert_eq!(h.maintain(Instant::now()).unwrap(), None);
    assert!(h.registry.entries.is_empty());
    assert!(!h.registry.buckets.contains_key(&bucket));
}

#[test]
fn a_refresh_pass_and_an_overdue_initial_retry_share_only_the_same_keys_read() {
    for retain_first in [false, true] {
        let mut h = Harness::new();
        let first_runs = Arc::new(AtomicUsize::new(0));
        let first = h.register(Probe::new(1, &first_runs)).unwrap();
        h.writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let runs = Arc::new(AtomicUsize::new(0));
        let (second, second_interest) = h.register(Probe::new(2, &runs)).unwrap();
        let abandoned = h.register(Probe::new(3, &runs)).unwrap();
        assert!(matches!(second.snapshot(), QueryState::Failed(error, None)
            if error.sqlite_code() == Some(libsqlite3_sys::SQLITE_BUSY)));
        let due = h.registry.entries[&second_interest.id].retry_at.unwrap();
        let retired_id = abandoned.1.id;
        drop(abandoned);
        let keep = retain_first.then_some(first);
        h.writer.execute_batch("ROLLBACK").unwrap();

        // The change counter did not move. A managed invalidation begins a pass
        // alongside the overdue retry, either for the same key or its predecessor.
        h.registry.invalidate();
        h.maintain(due).unwrap();
        assert!(!h.registry.retries.iter().any(|(_, id)| *id == retired_id));
        assert_eq!(
            first_runs.load(Ordering::Relaxed),
            1 + usize::from(retain_first)
        );
        assert_eq!(runs.load(Ordering::Relaxed), 1);
        assert!(matches!(second.snapshot(), QueryState::Ready(value) if *value == 2));
        drop(keep);
    }
}

#[test]
fn recovery_cancels_the_old_retry_and_resets_the_next_delay() {
    let mut h = Harness::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let (cursor, interest) = h.register(Probe::new(1, &reads)).unwrap();
    let id = interest.id;

    let mut delay = super::FIRST_RETRY;
    h.writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    for _ in 0..9 {
        let before = Instant::now();
        h.registry.refresh(&mut h.reader, id).unwrap();
        let deadline = h.registry.entries[&id].retry_at.unwrap();
        assert!((before + delay..=Instant::now() + delay).contains(&deadline));
        assert!(h.registry.retries.iter().copied().eq([(deadline, id)]));
        delay = (delay * 2).min(super::MAX_RETRY);
    }
    h.writer.execute_batch("ROLLBACK").unwrap();
    h.registry.refresh(&mut h.reader, id).unwrap();
    assert!(matches!(cursor.snapshot(), QueryState::Ready(value) if *value == 1));
    assert!(h.registry.retries.is_empty());

    h.writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let before = Instant::now();
    h.registry.refresh(&mut h.reader, id).unwrap();
    let deadline = h.registry.entries[&id].retry_at.unwrap();
    assert!(
        (before + super::FIRST_RETRY..=Instant::now() + super::FIRST_RETRY).contains(&deadline)
    );
    drop(interest);
    h.registry.reap();
    assert!(h.registry.retries.is_empty());
    h.writer.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn monitoring_backoff_preserves_new_registrations_and_recovers_without_a_counter_change() {
    let mut h = Harness::new();
    let denied = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(AtomicUsize::new(0));
    let switch = Arc::clone(&denied);
    let calls = Arc::clone(&samples);
    h.reader.on_authorize(move |action| match action {
        AuthorizerContext::Pragma(p) if p.name == Some("data_version") => {
            calls.fetch_add(1, Ordering::Relaxed);
            if switch.load(Ordering::Relaxed) {
                AuthorizerDecision::Deny
            } else {
                AuthorizerDecision::Allow
            }
        }
        _ => AuthorizerDecision::Allow,
    });
    let runs = Arc::new(AtomicUsize::new(0));
    let (first, _first) = h.register(Probe::new(1, &runs)).unwrap();
    let version = h.registry.monitor.version;
    denied.store(true, Ordering::Relaxed);
    h.registry.sample(&mut h.reader);
    assert!(
        matches!(first.snapshot(), QueryState::Failed(error, Some(last))
        if error.operation() == Operation::Monitor && *last == 1)
    );
    let (second, _second) = h.register(Probe::new(2, &runs)).unwrap();
    assert!(
        matches!(second.snapshot(), QueryState::Failed(error, None) if error.operation() == Operation::Monitor)
    );

    let samples_before = samples.load(Ordering::Relaxed);
    let retry = h.registry.monitor.next.unwrap();
    h.registry.invalidate();
    assert_eq!(
        h.maintain(retry.checked_sub(Duration::from_nanos(1)).unwrap())
            .unwrap(),
        Some(retry)
    );
    assert_eq!(samples.load(Ordering::Relaxed), samples_before);
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    denied.store(false, Ordering::Relaxed);
    h.maintain(retry).unwrap();
    h.maintain(retry).unwrap();
    assert_eq!(h.registry.monitor.version, version);
    assert!(matches!(first.snapshot(), QueryState::Ready(value) if *value == 1));
    assert!(matches!(second.snapshot(), QueryState::Ready(value) if *value == 2));
    assert_eq!(runs.load(Ordering::Relaxed), 3);
}

#[test]
fn lost_read_transaction_stops_registration_automatic_refresh_and_retry() {
    #[derive(Clone, Copy)]
    enum Route {
        Register,
        Pass,
        Retry,
    }
    for route in [Route::Register, Route::Pass, Route::Retry] {
        let mut h = Harness::new();
        let reads = Arc::new(AtomicUsize::new(0));
        let anchor = match route {
            Route::Register => None,
            Route::Pass | Route::Retry => Some(h.register(Probe::new(1, &reads)).unwrap()),
        };
        let retrying = matches!(route, Route::Retry).then(|| {
            h.writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
            let lease = h.register(Probe::new(2, &reads)).unwrap();
            assert!(matches!(lease.0.snapshot(), QueryState::Failed(error, None)
                if error.kind() == ErrorKind::Contention));
            h.writer.execute_batch("ROLLBACK").unwrap();
            lease
        });

        // A missing table makes fetch fail. Denying ROLLBACK on that exact
        // connection loses the read transaction, not just one query's answer.
        h.writer.execute_batch("DROP TABLE marker").unwrap();
        h.reader.on_authorize(|action| match action {
            AuthorizerContext::Transaction(tx) if tx.operation == Some("ROLLBACK") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        let lost = match route {
            Route::Register => h.register(Probe::new(1, &reads)).map(|_| ()).unwrap_err(),
            Route::Pass => {
                h.registry.invalidate();
                h.maintain(Instant::now()).unwrap_err()
            }
            Route::Retry => {
                let due = h.registry.retries.first().unwrap().0;
                h.maintain(due).unwrap_err()
            }
        };
        assert_eq!(lost.kind(), ErrorKind::WorkerLost);
        assert!(lost.rollback_error().is_some());
        if let Some((cursor, _lease)) = anchor {
            assert!(matches!(cursor.snapshot(), QueryState::Ready(row) if *row == 1));
        } else {
            assert!(h.registry.entries.is_empty());
        }
        if let Some((cursor, _lease)) = retrying {
            assert!(matches!(cursor.snapshot(), QueryState::Failed(error, None)
                if error.kind() == ErrorKind::Contention));
        }
    }
}
