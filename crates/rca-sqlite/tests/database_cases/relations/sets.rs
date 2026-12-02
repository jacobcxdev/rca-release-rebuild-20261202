//! Executes typed SQLite set operations and distinguishes omitted arms from empty results.

use diesel::{prelude::*, query_dsl::positional_order_dsl::PositionalOrderDsl};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadResult};
use rusqlite::Connection;

diesel::table! {
    incoming(id) {
        id -> Integer,
        value -> Nullable<Integer>,
    }
}

diesel::table! {
    archived(id) {
        id -> Integer,
        value -> Nullable<Integer>,
    }
}

diesel::table! {
    combined(id) {
        id -> Integer,
        value -> Nullable<Integer>,
    }
}

fn data() -> (tempfile::TempDir, Database, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reports.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE incoming(id INTEGER PRIMARY KEY, value INTEGER);
         CREATE TABLE archived(id INTEGER PRIMARY KEY, value INTEGER);
         CREATE TABLE combined(id INTEGER PRIMARY KEY, value INTEGER);
         INSERT INTO incoming(value) VALUES (4),(NULL),(2),(2),(NULL);
         INSERT INTO archived(value) VALUES (3),(2),(NULL),(3);",
        )
        .unwrap();
    (dir, block_on(Database::open(path)).unwrap(), oracle)
}

#[derive(Clone, Copy)]
enum Set {
    Union,
    UnionAll,
    Intersect,
    Except,
}

type Rows = Vec<Option<i32>>;

/// Each supplied cutoff selects an arm. No arms means no database admission.
fn values(
    db: &Database,
    operation: Set,
    left: Option<i32>,
    right: Option<i32>,
) -> ReadResult<Option<Rows>> {
    if left.is_none() && right.is_none() {
        return Ok(None);
    }
    block_on(db.read_with(move |conn| {
        let left = left.map(|end| {
            incoming::table
                .filter(incoming::id.le(end))
                .select(incoming::value)
        });
        let right = right.map(|end| {
            archived::table
                .filter(archived::id.le(end))
                .select(archived::value)
        });
        let rows = match (left, right) {
            (Some(a), Some(b)) => match operation {
                Set::Union => a.union(b).positional_order_by(1).load(conn)?,
                Set::UnionAll => a.union_all(b).positional_order_by(1).load(conn)?,
                Set::Intersect => a.intersect(b).positional_order_by(1).load(conn)?,
                Set::Except => a.except(b).positional_order_by(1).load(conn)?,
            },
            (Some(a), None) => a.order(incoming::value).load(conn)?,
            (None, Some(b)) => b.order(archived::value).load(conn)?,
            (None, None) => unreachable!("at least one query arm is active"),
        };
        Ok(Some(rows))
    }))
}

#[test]
fn final_order_nulls_and_duplicates_follow_each_compound_operator() {
    let (_dir, db, _) = data();
    let run = |operator| values(&db, operator, Some(5), Some(4)).unwrap().unwrap();
    assert_eq!(run(Set::Union), [None, Some(2), Some(3), Some(4)]);
    assert_eq!(
        run(Set::UnionAll),
        [
            None,
            None,
            None,
            Some(2),
            Some(2),
            Some(2),
            Some(3),
            Some(3),
            Some(4)
        ]
    );
    assert_eq!(run(Set::Intersect), [None, Some(2)]);
    assert_eq!(run(Set::Except), [Some(4)]);
    block_on(db.close()).unwrap();
}

#[test]
fn an_inactive_arm_is_omitted_and_an_active_empty_arm_keeps_its_operator() {
    let (_dir, db, oracle) = data();
    let full = Some(5);
    let empty = Some(0);
    assert_eq!(
        values(&db, Set::Intersect, full, empty).unwrap(),
        Some(vec![])
    );
    assert_eq!(
        values(&db, Set::Except, full, empty).unwrap(),
        Some(vec![None, Some(2), Some(4)])
    );
    assert_eq!(values(&db, Set::Except, empty, full).unwrap(), Some(vec![]));
    assert_eq!(
        values(&db, Set::Intersect, empty, full).unwrap(),
        Some(vec![])
    );
    for op in [Set::Intersect, Set::Except] {
        assert_eq!(
            values(&db, op, None, full).unwrap(),
            Some(vec![None, Some(2), Some(3), Some(3)])
        );
    }

    // A dangling reference would now fail even if its predicate returned no rows.
    oracle.execute_batch("DROP TABLE archived").unwrap();
    for op in [Set::Union, Set::UnionAll, Set::Intersect, Set::Except] {
        assert_eq!(
            values(&db, op, full, None).unwrap(),
            Some(vec![None, None, Some(2), Some(2), Some(4)])
        );
    }
    assert_eq!(
        values(&db, Set::Intersect, full, empty).unwrap_err().kind(),
        ErrorKind::Query
    );
    block_on(db.close()).unwrap();
    assert_eq!(values(&db, Set::UnionAll, None, None).unwrap(), None);
}

#[test]
fn an_insert_select_consumes_the_compound_without_materialising_its_rows() {
    let (_dir, db, oracle) = data();
    let inserted = block_on(db.write(|conn| {
        let input = incoming::table.select(incoming::value).union_all(
            archived::table
                .filter(archived::id.le(2))
                .select(archived::value),
        );
        diesel::insert_into(combined::table)
            .values(input)
            .into_columns(combined::value)
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(inserted, 7);
    let rows = oracle
        .prepare("SELECT value FROM combined ORDER BY value")
        .unwrap()
        .query_map([], |row| row.get::<_, Option<i32>>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [None, None, Some(2), Some(2), Some(2), Some(3), Some(4)]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn replacing_a_whole_page_selects_its_bounds_before_building_the_statement() {
    let (_dir, db, _) = data();
    let original = (Some(4_i64), Some(1_i64));
    let page = |replacement: Option<(Option<i64>, Option<i64>)>| {
        block_on(db.read_with(move |conn| {
            let (limit, offset) = replacement.unwrap_or(original);
            let mut ids = incoming::table
                .select(incoming::id)
                .order(incoming::id)
                .into_boxed();
            if let Some(limit) = limit {
                ids = ids.limit(limit);
            }
            if let Some(offset) = offset {
                ids = ids.offset(offset);
            }
            Ok(ids.load::<i32>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(page(None), [2, 3, 4, 5]);
    assert_eq!(page(Some((Some(2), None))), [1, 2]);
    assert_eq!(page(Some((None, Some(3)))), [4, 5]);
    assert_eq!(page(Some((None, None))), [1, 2, 3, 4, 5]);
    block_on(db.close()).unwrap();
}

#[test]
fn sqlite_evaluates_bound_pagination_expressions_in_explicit_sql() {
    use diesel::sql_types::{BigInt, Integer};
    #[derive(QueryableByName)]
    struct Selected {
        #[diesel(sql_type = Integer)]
        id: i32,
    }

    let (_dir, db, _) = data();
    let ids = |size: i64, page: i64| {
        block_on(db.read_with(move |conn| {
            let rows = diesel::sql_query(
                "SELECT id FROM incoming ORDER BY id LIMIT (?1 + 1) OFFSET (?1 * ?2)",
            )
            .bind::<BigInt, _>(size)
            .bind::<BigInt, _>(page)
            .load::<Selected>(conn)?;
            Ok(rows.into_iter().map(|row| row.id).collect::<Vec<_>>())
        }))
        .unwrap()
    };
    assert_eq!(ids(2, 1), [3, 4, 5]);
    assert_eq!(ids(1, 0), [1, 2]);
    assert_eq!(ids(2, 3), Vec::<i32>::new());
    block_on(db.close()).unwrap();
}
