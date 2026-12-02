//! A query can change tables without missing a commit to its new input.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use diesel::prelude::*;
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision, SqliteLimit};

use super::{ScoreTable, confirm, left_scores, records, right_scores, with_reader};
use crate::{ErrorKind, QueryFamily, QueryReader, QueryState, ReadResult};

thread_local! {
    static FETCHES: Cell<u32> = const { Cell::new(0) };
    static AFTER_SELECTOR: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

fn selected_score(reader: &mut QueryReader<'_>) -> ReadResult<i64> {
    FETCHES.set(FETCHES.get() + 1);
    let selected: i64 = reader.one(records::table.find(1_i64).select(records::score))?;
    if let Some(after) = AFTER_SELECTOR.take() {
        after();
    }
    if selected == 10 {
        reader.one(left_scores::table.find(1_i64).select(left_scores::score))
    } else {
        reader.one(right_scores::table.find(1_i64).select(right_scores::score))
    }
}

#[test]
fn varying_reads_replace_the_old_table_and_keep_a_commit_made_during_the_switch() {
    with_reader(|conn, registry, driver| {
        let driver = Rc::new(driver);
        // These exact query types already have ordinary prepared statements on this connection.
        records::table
            .find(1_i64)
            .select(records::score)
            .get_result::<i64>(conn)?;
        left_scores::table
            .find(1_i64)
            .select(left_scores::score)
            .get_result::<i64>(conn)?;
        right_scores::table
            .find(1_i64)
            .select(right_scores::score)
            .get_result::<i64>(conn)?;
        let query = QueryFamily::tracked(|(), reader| selected_score(reader));
        let (cursor, _lease) = registry.register(
            conn,
            query.bind(()),
            Some(PartialEq::eq),
            driver.workers.clone(),
        )?;
        let check = |answer, fetches| {
            assert!(matches!(cursor.snapshot(), QueryState::Ready(value) if *value == answer));
            assert_eq!(FETCHES.get(), fetches);
        };
        check(0, 1);
        let mut process = |change| -> ReadResult<()> {
            registry.invalidate_changes(change);
            registry.sample(conn);
            let now = confirm(registry);
            while registry.pass.is_some() {
                registry.maintain(conn, now)?;
            }
            Ok(())
        };
        process(driver.write_to(ScoreTable::Right, 1, 2))?;
        check(0, 1);
        process(driver.write_to(ScoreTable::Left, 1, 1))?;
        check(1, 2);

        // The fetch has read the selector in its pinned snapshot. The writer commits to
        // right_scores before the fetch reads that table. Only the next fetch sees the new score.
        let concurrent = Rc::new(Cell::new(None));
        let pending = Rc::clone(&concurrent);
        let writer = Rc::clone(&driver);
        AFTER_SELECTOR.set(Some(Box::new(move || {
            pending.set(Some(writer.write_to(ScoreTable::Right, 1, 3)));
        })));
        process(driver.write(1, 20))?;
        check(2, 3);
        process(concurrent.take().expect("the second writer committed"))?;
        check(3, 4);
        process(driver.write_to(ScoreTable::Left, 1, 9))?;
        check(3, 4);
        Ok(())
    });
}

#[test]
fn a_tracked_subscription_keeps_its_last_value_on_pin_failure_and_policy_handoff() {
    with_reader(|conn, registry, driver| {
        let query = QueryFamily::tracked(|(), reader| selected_score(reader));
        let (cursor, lease) = registry.register(
            conn,
            query.bind(()),
            Some(PartialEq::eq),
            driver.workers.clone(),
        )?;
        assert!(matches!(cursor.snapshot(), QueryState::Ready(v) if *v == 0));

        // BEGIN and ROLLBACK still fit, but the schema pin cannot run.
        let old = conn.set_limit(SqliteLimit::SqlLength, 12).unwrap();
        registry.refresh(conn, lease.id)?;
        assert!(matches!(cursor.snapshot(), QueryState::Failed(e, Some(v))
            if e.kind() == ErrorKind::Query && *v == 0));
        assert_eq!(FETCHES.get(), 1, "the failed pin must precede the fetch");
        conn.set_limit(SqliteLimit::SqlLength, old).unwrap();
        registry.refresh(conn, lease.id)?;
        assert!(matches!(cursor.snapshot(), QueryState::Ready(v) if *v == 0));

        // The old region could skip this write. The new policy denies the actual read.
        registry.invalidate_changes(driver.write_to(ScoreTable::Right, 1, 42));
        registry.sample(conn);
        let now = confirm(registry);
        assert!(
            registry.entries[&lease.id]
                .live
                .silent_for("right_scores", 1)
        );
        registry.policy.as_ref().unwrap().revoke();
        conn.on_authorize(|action| match action {
            AuthorizerContext::Read(read) if read.table == Some("left_scores") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        registry.maintain(conn, now)?;
        assert!(matches!(cursor.snapshot(), QueryState::Failed(e, Some(v))
            if e.kind() == ErrorKind::Query && *v == 0));
        assert_eq!(
            FETCHES.get(),
            3,
            "the old region cannot skip the new policy"
        );
        assert!(registry.epoch.get().is_none());
        Ok(())
    });
}

#[test]
fn an_unrestricted_write_retires_read_tracking_without_retiring_the_subscription() {
    use crate::Database;
    use futures_executor::block_on;
    use std::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scores.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE left_scores(id INTEGER PRIMARY KEY, score INTEGER NOT NULL);
                        INSERT INTO left_scores VALUES (1, 0)",
        )
        .unwrap();
    let (sender, receipt) = mpsc::channel();
    let db = block_on(
        Database::builder(path)
            .track_keyed_updates()
            .install_reader_policy(move |slot| sender.send(slot.install_transparent()).unwrap())
            .open(),
    )
    .unwrap();
    let receipt = receipt.recv().unwrap();
    let scores =
        QueryFamily::tracked(|(), r| r.one::<i64>(left_scores::table.select(left_scores::score)));
    let mut sub = block_on(db.observe(scores.bind(()))).unwrap();
    assert!(matches!(block_on(sub.next()), Some(QueryState::Ready(v)) if *v == 0));
    assert!(receipt.active());

    block_on(db.write(|conn| {
        diesel::update(left_scores::table)
            .set(left_scores::score.eq(7_i64))
            .execute(conn)
    }))
    .unwrap();
    assert!(!receipt.active());
    assert!(matches!(block_on(sub.next()), Some(QueryState::Ready(v)) if *v == 7));
    block_on(db.close()).unwrap();
}
