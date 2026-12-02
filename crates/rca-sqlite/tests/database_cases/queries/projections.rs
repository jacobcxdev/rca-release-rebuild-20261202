//! Compares ordered application projections with independently read SQLite rows.

use diesel::{
    connection::DefaultLoadingMode,
    prelude::*,
    sql_types::{BigInt, Integer},
};
use futures_executor::block_on;
use rca_sqlite::{Database, QueryState, ReadResult, Request};
use rusqlite::Connection;

diesel::table! {
    boards(id) {
        id -> Integer,
        title -> Text,
    }
}

diesel::table! {
    cards(id) {
        id -> Integer,
        board_id -> Nullable<Integer>,
        weight -> Integer,
    }
}

diesel::joinable!(cards -> boards(board_id));
diesel::allow_tables_to_appear_in_same_query!(cards, boards);

#[derive(Debug, PartialEq, Eq)]
struct Section {
    board: Option<(i32, String)>,
    ids: Vec<i32>,
}

#[derive(Debug, PartialEq, Eq, QueryableByName)]
struct Ranked {
    #[diesel(sql_type = Integer)]
    id: i32,
    #[diesel(sql_type = BigInt)]
    position: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct Projection {
    sections: Vec<Section>,
    count: i64,
    top: Vec<Ranked>,
}

#[derive(PartialEq, Eq, Hash)]
struct Summary;

impl Request for Summary {
    type Output = Projection;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Projection> {
        let rows = cards::table
            .left_join(boards::table)
            .select(((boards::id, boards::title).nullable(), cards::id))
            .order((
                boards::title.asc(),
                boards::id.asc(),
                cards::weight.desc(),
                cards::id.asc(),
            ))
            .load::<(Option<(i32, String)>, i32)>(conn)?;
        let sections = rows
            .chunk_by(|a, b| a.0 == b.0)
            .map(|group| Section {
                board: group[0].0.clone(),
                ids: group.iter().map(|row| row.1).collect(),
            })
            .collect();
        let count = cards::table.count().get_result(conn)?;
        let top = diesel::sql_query(
            "SELECT id, position FROM (
                SELECT id, row_number() OVER (ORDER BY weight DESC,id) AS position FROM cards
             ) WHERE position <= ? ORDER BY position",
        )
        .bind::<BigInt, _>(3_i64)
        .load(conn)?;
        Ok(Projection {
            sections,
            count,
            top,
        })
    }
}

fn check_top(oracle: &Connection, actual: &Projection) {
    // The oracle neither ranks in SQL nor repeats the window's WHERE clause.
    let mut rows = oracle
        .prepare("SELECT id,weight FROM cards")
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, i32>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(actual.count, i64::try_from(rows.len()).unwrap());
    rows.sort_by_key(|&(id, weight)| (std::cmp::Reverse(weight), id));
    let expected: Vec<_> = rows
        .iter()
        .take(3)
        .zip(1_i64..)
        .map(|(&(id, _), position)| Ranked { id, position })
        .collect();
    assert_eq!(actual.top, expected);
}

fn section(board: Option<(i32, &str)>, ids: &[i32]) -> Section {
    Section {
        board: board.map(|(id, title)| (id, title.to_owned())),
        ids: ids.to_vec(),
    }
}

#[test]
fn a_compound_read_keeps_its_snapshot_across_an_independent_commit() {
    use std::{sync::mpsc, thread, time::Duration};

    const LIMIT: Duration = Duration::from_secs(10);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("boards.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "CREATE TABLE boards(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
             INSERT INTO boards VALUES (10,'first'),(20,'second');",
        )
        .unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    let ordered_rows = |conn: &mut SqliteConnection| -> ReadResult<Vec<(i32, String)>> {
        Ok(boards::table.order(boards::id).load(conn)?)
    };
    let (counted, first_read) = mpsc::channel();
    let (committed, resume) = mpsc::channel();
    let (count, rows) = thread::scope(|scope| {
        let write = scope.spawn(move || {
            assert_eq!(first_read.recv_timeout(LIMIT).unwrap(), 2);
            writer
                .execute_batch(
                    "BEGIN IMMEDIATE;
                     UPDATE boards SET title='changed' WHERE id=10;
                     DELETE FROM boards WHERE id=20;
                     INSERT INTO boards VALUES (30,'new'),(40,'last');
                     COMMIT;",
                )
                .unwrap();
            committed.send(()).unwrap();
        });
        let snapshot = block_on(db.read_with(move |conn| {
            let count = boards::table.count().get_result::<i64>(conn)?;
            counted.send(count).unwrap();
            resume.recv_timeout(LIMIT).unwrap();
            Ok((count, ordered_rows(conn)?))
        }))
        .unwrap();
        write.join().unwrap();
        snapshot
    });
    assert_eq!(count, 2);
    assert_eq!(rows, [(10, "first".to_owned()), (20, "second".to_owned())]);
    assert_eq!(
        block_on(db.read_with(ordered_rows)).unwrap(),
        [
            (10, "changed".to_owned()),
            (30, "new".to_owned()),
            (40, "last".to_owned()),
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn sections_preserve_joined_rows_and_a_previous_outsider_enters_the_top_three() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scores.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE boards(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
         CREATE TABLE cards(id INTEGER PRIMARY KEY, board_id INTEGER REFERENCES boards(id), weight INTEGER NOT NULL);
         INSERT INTO boards VALUES(1,''),(2,'A'),(3,'A');
         INSERT INTO cards VALUES(1,NULL,2),(2,1,9),(3,2,8),(4,2,9),(5,2,9),(6,3,1);",
    ).unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    let mut live = block_on(db.observe(Summary)).unwrap();
    let Some(QueryState::Ready(original)) = block_on(live.next()) else {
        panic!("expected the initial scores")
    };
    assert_eq!(
        original.sections,
        [
            section(None, &[1]),
            section(Some((1, "")), &[2]),
            section(Some((2, "A")), &[4, 5, 3]),
            section(Some((3, "A")), &[6]),
        ]
    );
    check_top(&oracle, &original);

    let update = crate::next_after(&mut live, || {
        let changed = block_on(db.write(|conn| {
            diesel::update(cards::table.find(6))
                .set(cards::weight.eq(12))
                .execute(conn)
        }))
        .unwrap();
        assert_eq!(changed, 1);
    });
    let QueryState::Ready(updated) = update else {
        panic!("expected the committed rank change")
    };
    check_top(&oracle, &updated);
    assert_eq!(updated.top[0].id, 6);
    assert_eq!(original.top[0].id, 2);
    assert_eq!(updated.sections, original.sections);

    // Drop a partial cursor before the next query on the same reader. Change the
    // schema from another connection, then reuse the same query shape and binds.
    let first_above = |bound| {
        block_on(db.read_with(move |conn| {
            let selected = cards::table
                .filter(cards::weight.gt(bound))
                .order(cards::id)
                .select(cards::id);
            let mut rows = selected.load_iter::<i32, DefaultLoadingMode>(conn)?;
            Ok(rows.next().transpose()?)
        }))
    };
    assert_eq!(first_above(1).unwrap(), Some(1));
    oracle
        .execute_batch("CREATE INDEX by_weight ON cards(weight)")
        .unwrap();
    assert_eq!(first_above(9).unwrap(), Some(6));
    assert_eq!(first_above(12).unwrap(), None);
    block_on(db.close()).unwrap();
}
