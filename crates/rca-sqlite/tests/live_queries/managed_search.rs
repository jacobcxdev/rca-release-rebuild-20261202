//! Checks a shared, joined search across unrelated writes and a trigger-maintained index.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use diesel::{connection::SimpleConnection, prelude::*};
use rca_sqlite::{ReadResult, Request, WriteError, fts};

use super::{Search, bounded, expected, next, open, ready, write};

diesel::table! { cards(id) { id -> Integer, list_id -> Integer, } }
diesel::table! { lists(id) { id -> Integer, visible -> Integer, } }
diesel::table! { words(rowid) { rowid -> Integer, body -> Text, } }
diesel::table! { audit(id) { id -> Integer, revision -> Integer, } }
diesel::allow_tables_to_appear_in_same_query!(cards, lists, words);

#[derive(Clone, Eq, Hash, PartialEq)]
struct Joined(Search);

impl Request for Joined {
    type Output = Vec<i32>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        Ok(cards::table
            .inner_join(lists::table.on(lists::id.eq(cards::list_id)))
            .inner_join(words::table.on(words::rowid.eq(cards::id)))
            .filter(lists::visible.eq(1))
            .filter(fts::matches(words::body, fts::Pattern::Phrase(self.0.term)))
            .select(cards::id)
            .order(cards::id)
            .load(conn)?)
    }
}

#[test]
fn shared_search_tracks_join_and_trigger_commits_across_unrelated_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("managed-search.sqlite"));
    oracle
        .execute_batch(
            "CREATE TABLE audit(id INTEGER PRIMARY KEY, revision INTEGER NOT NULL);
             CREATE TABLE edits(card_id INTEGER PRIMARY KEY, body TEXT NOT NULL);
             CREATE TRIGGER edit_words AFTER INSERT ON edits BEGIN
               UPDATE words SET body = new.body WHERE rowid = new.card_id;
             END;",
        )
        .unwrap();
    let search = Joined(Search::new("sun"));
    let calls = Arc::clone(&search.0.calls);
    let mut a = bounded(db.observe(search.clone())).unwrap();
    let mut b = bounded(db.observe(search)).unwrap();
    let initial = next(&mut a);
    assert_eq!(*initial, [10]);
    assert!(Arc::ptr_eq(&initial, &next(&mut b)));
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let reject = bounded(db.write(|conn| {
        conn.batch_execute("INSERT INTO edits VALUES (30, 'sun')")
            .unwrap();
        Err::<(), _>("undo search edit")
    }));
    assert!(matches!(
        reject,
        Err(WriteError::Rejected("undo search edit"))
    ));
    assert_eq!(expected(&oracle, "sun"), *initial);

    write(&db, "INSERT INTO audit VALUES (1, 0)");
    for revision in 1..=3 {
        let changed = bounded(db.write(move |conn| {
            diesel::update(audit::table.find(1))
                .set(audit::revision.eq(revision))
                .execute(conn)
        }))
        .unwrap();
        assert_eq!(changed, 1);
    }
    assert_eq!(*ready(a.snapshot()), *initial);
    assert_eq!(*ready(b.snapshot()), *initial);

    // A lease must deliver the committed rows without help from a manual refresh.
    for (sql, ids) in [
        ("UPDATE lists SET visible=1 WHERE id=2", [10, 20].as_slice()),
        (
            "INSERT INTO edits VALUES (30, 'sun')",
            [10, 20, 30].as_slice(),
        ),
    ] {
        write(&db, sql);
        let result = next(&mut a);
        assert_eq!(*result, expected(&oracle, "sun"));
        assert_eq!(result.as_slice(), ids);
        assert_eq!(next(&mut b), result);
    }
    bounded(db.close()).unwrap();
}
