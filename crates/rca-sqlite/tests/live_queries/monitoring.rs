//! Checks the change monitor and the lifetime of SQLite snapshots.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use diesel::Connection as _;
use diesel::connection::{InstrumentationEvent, SimpleConnection};
use diesel::prelude::*;
use diesel::sql_types::Integer;
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision};
use futures_util::FutureExt;
use rca_sqlite::{Database, Operation, QueryState, ReadResult, Request};
use rusqlite::Connection;

use super::{LIMIT, ReadGate, bounded, next, write};

#[test]
fn one_subscription_observes_both_tables_after_a_prior_lookup() {
    diesel::table! { lists (id) { id -> Integer, visible -> Integer, } }
    diesel::table! { cards (id) { id -> Integer, list_id -> Integer, } }

    fn visibility(conn: &mut SqliteConnection, id: i32) -> QueryResult<i32> {
        lists::table.find(id).select(lists::visible).first(conn)
    }

    let dir = tempfile::tempdir().unwrap();
    let (db, _) = super::open(&dir.path().join("list-summary.sqlite"));
    // Run the same list lookup before the subscriber starts.
    assert_eq!(
        bounded(db.read_with(|conn| Ok(visibility(conn, 1)?))).unwrap(),
        1
    );

    let summary = rca_sqlite::QueryFamily::new(|id: &i32, conn| {
        let count = cards::table
            .filter(cards::list_id.eq(*id))
            .count()
            .get_result::<i64>(conn)?;
        Ok((count, visibility(conn, *id)?))
    });
    let mut answers = bounded(db.observe(summary.bind(1))).unwrap();
    assert_eq!(*next(&mut answers), (2, 1));

    // Each table must wake the subscriber, without an explicit refresh.
    write(&db, "UPDATE lists SET visible=0 WHERE id=1");
    assert_eq!(*next(&mut answers), (2, 0));
    write(&db, "DELETE FROM cards WHERE id=10");
    assert_eq!(*next(&mut answers), (1, 0));
    bounded(db.close()).unwrap();
}

#[test]
fn grouped_observation_keeps_each_parent_after_its_last_child_is_deleted() {
    diesel::table! { lists (id) { id -> Integer, } }
    diesel::table! { cards (id) { id -> Integer, list_id -> Integer, } }
    diesel::joinable!(cards -> lists (list_id));
    diesel::allow_tables_to_appear_in_same_query!(cards, lists);

    let dir = tempfile::tempdir().unwrap();
    let (db, _) = super::open(&dir.path().join("counts.sqlite"));
    write(&db, "DELETE FROM cards WHERE list_id = 2");
    let counts = rca_sqlite::QueryFamily::new(|(): &(), conn| {
        Ok(lists::table
            .left_join(cards::table)
            .group_by(lists::id)
            .select((lists::id, diesel::dsl::count(cards::id.nullable())))
            .order(lists::id)
            .load::<(i32, i64)>(conn)?)
    });
    let mut answers = bounded(db.observe(counts.bind(()))).unwrap();
    assert_eq!(*next(&mut answers), [(1, 2), (2, 0)]);
    write(&db, "DELETE FROM cards WHERE list_id = 1");
    assert_eq!(*next(&mut answers), [(1, 0), (2, 0)]);
    bounded(db.close()).unwrap();
}

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
struct Epoch;

#[derive(QueryableByName)]
struct Row {
    #[diesel(sql_type = Integer)]
    epoch: i32,
}

impl Request for Epoch {
    type Output = i32;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<i32> {
        Ok(diesel::sql_query("SELECT epoch FROM marker")
            .get_result::<Row>(conn)?
            .epoch)
    }
}

#[test]
fn live_read_reports_revoked_access_and_recovers_after_a_grant() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("access.sqlite");
    let main = Connection::open(&path).unwrap();
    main.execute_batch("CREATE TABLE marker(epoch INTEGER); INSERT INTO marker VALUES(17)")
        .unwrap();
    let policy_path = dir.path().join("rules.sqlite");
    let policy = Connection::open(&policy_path).unwrap();
    policy
        .execute_batch(
            "CREATE TABLE access_rule(allowed INTEGER); INSERT INTO access_rule VALUES(1)",
        )
        .unwrap();

    let db = bounded(
        Database::builder(&path)
            .writer_temp_schema("CREATE TEMP TABLE activity(id INTEGER)")
            .configure_connections(move |conn| {
                // The application's policy reads committed rules on its own read-only connection.
                let rules = Connection::open_with_flags(
                    &policy_path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                conn.on_authorize(move |action| match action {
                    AuthorizerContext::Read(read)
                        if read.table == Some("marker")
                            && !rules
                                .query_row("SELECT allowed FROM access_rule", [], |row| row.get(0))
                                .unwrap_or(false) =>
                    {
                        AuthorizerDecision::Deny
                    }
                    _ => AuthorizerDecision::Allow,
                });
                Ok::<_, rusqlite::Error>(())
            })
            .open(),
    )
    .unwrap();
    // Park the first fetch after it reads the allowed row, but before the lease exists.
    let (captured, fetched) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    bounded(db.read_with(move |conn| {
        let mut gate = Some(ReadGate { captured, resume });
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if let InstrumentationEvent::FinishQuery {
                query, error: None, ..
            } = event
                && query.to_string().starts_with("SELECT epoch FROM marker")
                && let Some(gate) = gate.take()
            {
                gate.captured.send(()).unwrap();
                gate.resume.recv_timeout(LIMIT).unwrap();
            }
        });
        Ok(())
    }))
    .unwrap();
    let mut registration = pin!(db.observe(Epoch));
    assert!(registration.as_mut().now_or_never().is_none());
    fetched.recv_timeout(LIMIT).unwrap();

    // Policy commits and TEMP writes leave main's change counter alone. Only
    // the managed commit wakes the observation; polling cannot rescue a missed wake.
    let main_version = || {
        main.query_row("PRAGMA main.data_version", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let initial_version = main_version();
    policy
        .execute("UPDATE access_rule SET allowed=0", [])
        .unwrap();
    write(&db, "INSERT INTO temp.activity VALUES(1)");
    release.send(()).unwrap();
    let mut lease = bounded(registration).unwrap();
    let mut state = bounded(lease.next());
    if let Some(QueryState::Ready(initial)) = &state {
        assert_eq!(**initial, 17);
        state = bounded(lease.next());
    }
    assert!(matches!(state, Some(QueryState::Failed(e, Some(last)))
        if e.operation() == Operation::Read && *last == 17));
    assert_eq!(
        bounded(db.read(Epoch)).unwrap_err().operation(),
        Operation::Read
    );
    policy
        .execute("UPDATE access_rule SET allowed=1", [])
        .unwrap();
    write(&db, "INSERT INTO temp.activity VALUES(2)");
    assert_eq!(*next(&mut lease), 17);
    assert_eq!(main_version(), initial_version);
    bounded(db.close()).unwrap();
}

#[test]
fn failed_monitor_keeps_last_good_until_a_successful_sample_and_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("monitor.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE marker(epoch INTEGER); INSERT INTO marker VALUES(1)")
        .unwrap();
    let deny_samples = Arc::new(AtomicBool::new(false));
    let switch = Arc::clone(&deny_samples);
    let db = bounded(
        Database::builder(&path)
            .configure_connections(move |conn| {
                let switch = Arc::clone(&switch);
                conn.on_authorize(move |action| match action {
                    AuthorizerContext::Pragma(pragma)
                        if pragma.name == Some("data_version")
                            && switch.load(Ordering::Acquire) =>
                    {
                        AuthorizerDecision::Deny
                    }
                    _ => AuthorizerDecision::Allow,
                });
                Ok::<_, std::io::Error>(())
            })
            .open(),
    )
    .unwrap();
    let mut lease = bounded(db.observe(Epoch)).unwrap();
    assert_eq!(*next(&mut lease), 1);
    deny_samples.store(true, Ordering::Release);
    write(&db, "UPDATE marker SET epoch=2");
    let failed = bounded(lease.next()).unwrap();
    assert!(matches!(failed, QueryState::Failed(ref e, Some(ref row))
        if e.operation() == Operation::Monitor && **row == 1));
    assert_eq!(bounded(db.read(Epoch)).unwrap(), 2);
    assert!(matches!(bounded(lease.refresh()), QueryState::Failed(_, Some(ref row)) if **row == 1));

    // No further managed write or manual refresh can mask a lost recovery wake.
    oracle.execute("UPDATE marker SET epoch=3", []).unwrap();
    deny_samples.store(false, Ordering::Release);
    assert_eq!(*next(&mut lease), 3);
    bounded(db.close()).unwrap();
}

#[test]
fn unread_lease_does_not_pin_frames_that_a_real_reader_would_keep() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.sqlite");
    let mut oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE marker(epoch INTEGER); INSERT INTO marker VALUES(1)")
        .unwrap();
    let db = bounded(
        Database::builder(&path)
            .configure_connections(|conn| conn.batch_execute("PRAGMA wal_autocheckpoint=0"))
            .open(),
    )
    .unwrap();
    let unread = bounded(db.observe(Epoch)).unwrap();
    let checkpoint = |conn: &Connection| {
        conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            Ok((row.get::<_, i32>(1)?, row.get::<_, i32>(2)?))
        })
        .unwrap()
    };

    let checkpointer = Connection::open(&path).unwrap();
    let held = oracle.transaction().unwrap();
    let epoch: i32 = held
        .query_row("SELECT epoch FROM marker", [], |r| r.get(0))
        .unwrap();
    assert_eq!(epoch, 1);
    for _ in 0..8 {
        write(&db, "UPDATE marker SET epoch=epoch+1");
    }
    assert!(matches!(bounded(unread.refresh()), QueryState::Ready(ref row) if **row == 9));
    let (log, done) = checkpoint(&checkpointer);
    assert!(
        log > done,
        "the independent read transaction must hold WAL frames"
    );

    held.commit().unwrap();
    let (log, done) = checkpoint(&checkpointer);
    assert!(log > 0);
    assert_eq!(
        done, log,
        "the unread lease must not hold a SQLite read transaction"
    );
    bounded(db.close()).unwrap();
}
