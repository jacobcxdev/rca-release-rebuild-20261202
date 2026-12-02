//! Checks application-owned FTS maintenance separately from observed query delivery.

use std::{
    collections::BTreeMap,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Integer, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Observation, QueryState, ReadResult, Request, WriteError};
use rusqlite::Connection;

// This installed fixture supports tag renames, link moves and card reparenting.
// FTS5 needs the OLD projected text to remove obsolete tokens. Cards retain
// those bytes; the independent oracle never reads those two columns.
const INSTALLED: &str = "
    PRAGMA foreign_keys=ON;
    CREATE TABLE lists(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
    CREATE TABLE cards(id INTEGER PRIMARY KEY, list_id INTEGER NOT NULL REFERENCES lists,
                       list_words TEXT NOT NULL DEFAULT '', tag_words TEXT NOT NULL DEFAULT '');
    CREATE TABLE tags(name TEXT PRIMARY KEY NOT NULL);
    CREATE TABLE links(card_id INTEGER NOT NULL REFERENCES cards,
                       tag TEXT NOT NULL REFERENCES tags(name) ON UPDATE CASCADE,
                       PRIMARY KEY(tag,card_id));
    INSERT INTO lists VALUES(1,'silver willow'),(2,'maple'),(3,'cedar');
    INSERT INTO cards(id,list_id) VALUES(10,1),(30,2),(20,3);
    INSERT INTO tags VALUES('urgent'),('garden'),('zen');
    INSERT INTO links VALUES(10,'urgent'),(10,'garden'),(30,'garden'),(30,'urgent'),(20,'zen');
    CREATE VIEW tag_text AS SELECT card_id,
        group_concat(tag,' ' ORDER BY tag COLLATE BINARY) AS words FROM links GROUP BY card_id;
    UPDATE cards SET list_words=(SELECT name FROM lists WHERE id=cards.list_id),
                     tag_words=(SELECT words FROM tag_text WHERE card_id=cards.id);
    CREATE VIRTUAL TABLE search USING fts5(list_words,tag_words,content='cards',content_rowid='id');
    INSERT INTO search(search) VALUES('rebuild');
    CREATE TRIGGER card_text AFTER UPDATE OF list_words,tag_words ON cards BEGIN
        INSERT INTO search(search,rowid,list_words,tag_words)
            VALUES('delete',old.id,old.list_words,old.tag_words);
        INSERT INTO search(rowid,list_words,tag_words) VALUES(new.id,new.list_words,new.tag_words);
    END;
    CREATE TRIGGER reparent AFTER UPDATE OF list_id ON cards BEGIN
        UPDATE cards SET list_words=(SELECT name FROM lists WHERE id=new.list_id) WHERE id=new.id;
    END;
    CREATE TRIGGER change_link AFTER UPDATE ON links BEGIN
        UPDATE cards SET tag_words=coalesce((SELECT words FROM tag_text WHERE card_id=cards.id),'')
            WHERE id IN (old.card_id,new.card_id);
    END;";

#[derive(Debug, Eq, PartialEq, QueryableByName)]
struct Hit {
    #[diesel(sql_type = Integer)]
    id: i32,
    #[diesel(sql_type = Text)]
    list: String,
    #[diesel(sql_type = Text)]
    tags: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Search(&'static str);

impl Request for Search {
    type Output = Vec<Hit>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(diesel::sql_query(
            "SELECT rowid AS id, highlight(search,0,'[',']') AS list,
                 highlight(search,1,'[',']') AS tags FROM search
             WHERE search MATCH ? ORDER BY rank,rowid",
        )
        .bind::<Text, _>(self.0)
        .load(conn)?)
    }
}

/// Reconstructs display bytes and rank order solely from the normalised data.
fn expected(oracle: &Connection, term: &str) -> Vec<Hit> {
    let mut statement = oracle
        .prepare(
            "SELECT cards.id,lists.name,tags.name FROM cards JOIN lists ON lists.id=cards.list_id
             LEFT JOIN links ON links.card_id=cards.id LEFT JOIN tags ON tags.name=links.tag",
        )
        .unwrap();
    let mut cursor = statement.query([]).unwrap();
    let mut cards = BTreeMap::<i32, (String, Vec<String>)>::new();
    while let Some(row) = cursor.next().unwrap() {
        let list = row.get(1).unwrap();
        let (_, tags) = cards.entry(row.get(0).unwrap()).or_insert((list, vec![]));
        if let Some(tag) = row.get::<_, Option<String>>(2).unwrap() {
            tags.push(tag);
        }
    }

    let mark = |text: &str| {
        text.split_ascii_whitespace()
            .map(|word| {
                if word == term {
                    format!("[{word}]")
                } else {
                    word.to_owned()
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut hits = Vec::new();
    for (id, (list, mut tags)) in cards {
        tags.sort_unstable();
        let words = list
            .split_ascii_whitespace()
            .chain(tags.iter().map(String::as_str));
        if words.clone().any(|word| word == term) {
            // Each search term occurs once per matching document. At equal
            // frequency and weights BM25 prefers the shorter document.
            hits.push((
                words.count(),
                Hit {
                    id,
                    list: mark(&list),
                    tags: mark(&tags.join(" ")),
                },
            ));
        }
    }
    hits.sort_unstable_by_key(|(length, hit)| (*length, hit.id));
    hits.into_iter().map(|(_, hit)| hit).collect()
}

fn check(db: &Database, oracle: &Connection, term: &'static str, ids: &[i32]) {
    let rows = expected(oracle, term);
    assert_eq!(
        rows.iter().map(|hit| hit.id).collect::<Vec<_>>(),
        ids,
        "{term}"
    );
    assert_eq!(block_on(db.read(Search(term))).unwrap(), rows, "{term}");
}

/// Waits for the observer's actual wake and reports a missing change within the failure bound.
fn next(lease: &mut Observation<Vec<Hit>>) -> Arc<Vec<Hit>> {
    struct Notify(thread::Thread);
    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut event = pin!(lease.next());
    loop {
        if let Poll::Ready(state) = event.as_mut().poll(&mut Context::from_waker(&waker)) {
            let Some(QueryState::Ready(rows)) = state else {
                panic!("expected a successful search, got {state:?}");
            };
            return rows;
        }
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .expect("no FTS update");
        thread::park_timeout(remaining);
    }
}

#[test]
fn derived_matches_follow_cascades_link_moves_reparenting_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cards.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(INSTALLED).unwrap();
    let db = block_on(Database::builder(&path).require_fts5(true).open()).unwrap();
    let mut live = block_on(db.observe(Search("orchard"))).unwrap();
    assert!(next(&mut live).is_empty());
    check(&db, &oracle, "garden", &[30, 10]);
    check(&db, &oracle, "zen", &[20]);

    // Change the available scan order. The two equivalent tag sets were
    // inserted in opposite orders; their marked-up bytes must remain stable.
    block_on(db.write(|conn| {
        conn.batch_execute(
            "CREATE INDEX descending_tags ON links(card_id,tag DESC);
         UPDATE tags SET name='orchard' WHERE name='garden';",
        )
    }))
    .unwrap();
    assert_eq!(*next(&mut live), expected(&oracle, "orchard"));
    check(&db, &oracle, "garden", &[]);
    check(&db, &oracle, "orchard", &[30, 10]);
    check(&db, &oracle, "zen", &[20]);

    // A separate connection cannot rely on TEMP triggers installed on the RCA writer.
    assert_eq!(
        oracle
            .execute(
                "UPDATE links SET card_id=20 WHERE card_id=10 AND tag='orchard'",
                [],
            )
            .unwrap(),
        1
    );
    assert_eq!(*next(&mut live), expected(&oracle, "orchard"));
    check(&db, &oracle, "orchard", &[20, 30]);
    check(&db, &oracle, "urgent", &[10, 30]);
    check(&db, &oracle, "maple", &[30]);
    check(&db, &oracle, "cedar", &[20]);

    block_on(db.write(|conn| conn.batch_execute("UPDATE cards SET list_id=3 WHERE id=30")))
        .unwrap();
    assert_eq!(*next(&mut live), expected(&oracle, "orchard"));
    check(&db, &oracle, "maple", &[]);
    check(&db, &oracle, "cedar", &[20, 30]);

    // The index really changed inside the rejected transaction. An empty
    // search afterwards is evidence of rollback, not of a trigger never firing.
    let rejected = block_on(db.write(|conn| -> ReadResult<()> {
        conn.batch_execute("UPDATE tags SET name='ghost' WHERE name='orchard'")?;
        let staged = Search("ghost").fetch(conn)?;
        assert_eq!(
            staged.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [20, 30]
        );
        Err(rca_sqlite::ReadError::application(std::io::Error::other(
            "reject rename",
        )))
    }));
    assert!(
        matches!(rejected, Err(WriteError::Rejected(reason)) if reason.kind() == ErrorKind::Application)
    );
    check(&db, &oracle, "ghost", &[]);
    check(&db, &oracle, "orchard", &[20, 30]);
    let QueryState::Ready(last) = live.snapshot() else {
        panic!("lost committed rows")
    };
    assert_eq!(*last, expected(&oracle, "orchard"));
    block_on(db.close()).unwrap();
}
