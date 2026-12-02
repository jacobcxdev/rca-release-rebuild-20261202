//! Checks application-owned filters, pagination, and summaries on managed readers.

use diesel::{
    dsl::{avg, count, count_star, max, min, not, sum},
    prelude::*,
    sql_types::{Double, Integer, Nullable, Text},
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::Database;
use rusqlite::Connection;

diesel::table! {
    queues(id) {
        id -> Integer,
        name -> Text,
    }
}

diesel::table! {
    tickets(id) {
        id -> Integer,
        queue_id -> Integer,
        label -> Text,
        score -> Nullable<Integer>,
        closed -> Nullable<Bool>,
        starred -> Bool,
    }
}

diesel::joinable!(tickets -> queues(queue_id));
diesel::allow_tables_to_appear_in_same_query!(tickets, queues);

#[diesel::declare_sql_function]
extern "SQL" {
    #[aggregate]
    fn total(value: Nullable<Integer>) -> Double;
    #[aggregate]
    fn group_concat(value: Text, separator: Text) -> Nullable<Text>;
}

fn inbox(reverse: bool) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox.sqlite");
    let seed = Connection::open(&path).unwrap();
    // The ticket ID is unique but is not the rowid: insertion order can change
    // without changing the public ID or the required order within an aggregate.
    seed.execute_batch(
        "CREATE TABLE queues(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE tickets(id INT PRIMARY KEY NOT NULL, queue_id INTEGER NOT NULL REFERENCES queues(id),
             label TEXT NOT NULL, score INTEGER, closed BOOLEAN, starred BOOLEAN NOT NULL);
         INSERT INTO queues VALUES (1,'desk'),(2,'field'),(3,'empty');",
    )
    .unwrap();
    let mut rows = [
        (1, 1, "x", Some(9), Some(true), false),
        (2, 1, "y", Some(9), Some(false), false),
        (3, 1, "x", None, None, true),
        (4, 2, "c", None, Some(false), true),
        (5, 2, "b", Some(1), Some(false), false),
        (6, 2, "a", Some(9), None, false),
        (7, 1, "y", Some(9), Some(false), true),
    ];
    if reverse {
        rows.reverse();
    }
    for row in rows {
        seed.execute("INSERT INTO tickets VALUES (?,?,?,?,?,?)", row)
            .unwrap();
    }
    (dir, block_on(Database::open(path)).unwrap())
}

#[test]
fn joined_inbox_filters_preserve_parentheses_and_unknown_status() {
    let (_dir, db) = inbox(false);
    let search = |queue: Option<&'static str>, require_open_for_all| {
        block_on(db.read_with(move |conn| {
            let mut query = tickets::table
                .inner_join(queues::table)
                .select(tickets::id)
                .order(tickets::id)
                .into_boxed::<Sqlite>()
                .filter(tickets::score.ge(9));
            if require_open_for_all {
                query = query
                    .or_filter(tickets::starred)
                    .filter(not(tickets::closed));
            } else {
                query = query.or_filter(tickets::starred.and(not(tickets::closed)));
            }
            if let Some(name) = queue {
                query = query.filter(queues::name.eq(name));
            }
            Ok(query.load::<i32>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(search(None, true), [2, 4, 7]);
    assert_eq!(search(None, false), [1, 2, 4, 6, 7]);
    assert_eq!(search(Some("desk"), true), [2, 7]);
    assert_eq!(search(Some("field"), false), [4, 6]);
    block_on(db.close()).unwrap();
}

type TicketIds = tickets::BoxedQuery<'static, Sqlite, Integer>;

fn paginate(mut ids: TicketIds, limit: Option<i64>, offset: Option<i64>) -> TicketIds {
    // Diesel accepts integer bounds. A missing modifier leaves that clause alone.
    if let Some(limit) = limit {
        ids = ids.limit(limit);
    }
    if let Some(offset) = offset {
        ids = ids.offset(offset);
    }
    ids
}

#[test]
fn changing_one_page_bound_preserves_the_other() {
    let (_dir, db) = inbox(false);
    let pages = block_on(db.read_with(|conn| {
        let ids = || {
            tickets::table
                .select(tickets::id)
                .order(tickets::id)
                .into_boxed()
        };
        let initial = || paginate(ids(), Some(4), Some(2));
        let queries = [
            paginate(ids(), None, None),
            paginate(ids(), Some(0), Some(1)),
            paginate(ids(), Some(-1), Some(4)),
            paginate(ids(), None, Some(4)),
            paginate(ids(), Some(3), Some(-1)),
            paginate(ids(), Some(100), Some(1)),
            paginate(ids(), Some(1), Some(100)),
            paginate(initial(), None, None),
            paginate(initial(), None, Some(3)),
            paginate(initial(), Some(2), None),
            // A replacement page starts from the unpaginated query, so the old
            // offset does not leak into a new pair that specifies only a limit.
            paginate(ids(), Some(2), None),
        ];
        Ok(queries
            .into_iter()
            .map(|q| q.load::<i32>(conn))
            .collect::<QueryResult<Vec<_>>>()?)
    }))
    .unwrap();
    let expected: &[&[i32]] = &[
        &[1, 2, 3, 4, 5, 6, 7],
        &[],
        &[5, 6, 7],
        &[5, 6, 7],
        &[1, 2, 3],
        &[2, 3, 4, 5, 6, 7],
        &[],
        &[3, 4, 5, 6],
        &[4, 5, 6, 7],
        &[3, 4],
        &[1, 2],
    ];
    assert_eq!(pages, expected);
    block_on(db.close()).unwrap();
}

#[test]
fn queue_facets_keep_null_keys_and_separate_having_from_distinct() {
    let (_dir, db) = inbox(false);
    let facets = |minimum| {
        block_on(db.read_with(move |conn| {
            let key = (tickets::queue_id, tickets::score);
            let mut query = tickets::table
                .group_by(key)
                .select((key, count_star()))
                .order(key)
                .into_boxed::<Sqlite>();
            if let Some(minimum) = minimum {
                query = query.having(count_star().ge(minimum));
            }
            Ok(query.load::<((i32, Option<i32>), i64)>(conn)?)
        }))
        .unwrap()
    };
    let all = [
        ((1, None), 1),
        ((1, Some(9)), 3),
        ((2, None), 1),
        ((2, Some(1)), 1),
        ((2, Some(9)), 1),
    ];
    assert_eq!(facets(None), all);
    assert_eq!(facets(Some(2_i64)), [((1, Some(9)), 3)]);

    let keys = |unique| {
        block_on(db.read_with(move |conn| {
            let key = (tickets::queue_id, tickets::score);
            let mut query = tickets::table.select(key).order(key).into_boxed::<Sqlite>();
            if unique {
                query = query.distinct();
            }
            Ok(query.load::<(i32, Option<i32>)>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(keys(true), all.map(|(key, _)| key));
    assert_eq!(
        keys(false),
        [
            (1, None),
            (1, Some(9)),
            (1, Some(9)),
            (1, Some(9)),
            (2, None),
            (2, Some(1)),
            (2, Some(9)),
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn ordered_labels_and_filtered_scores_do_not_depend_on_insertion_order() {
    for reverse in [false, true] {
        let (_dir, db) = inbox(reverse);
        let rows = block_on(db.read_with(|conn| {
            Ok(queues::table
                .left_join(tickets::table)
                .group_by(queues::id)
                .select((
                    queues::id,
                    count(tickets::id.nullable()),
                    count(tickets::id.nullable()).aggregate_filter(tickets::starred),
                    group_concat(tickets::label, " | ")
                        .aggregate_order(tickets::id.desc())
                        .nullable(),
                ))
                .order(queues::id)
                .load::<(i32, i64, i64, Option<String>)>(conn)?)
        }))
        .unwrap();
        assert_eq!(
            rows,
            [
                (1, 4, 2, Some("y | x | y | x".to_owned())),
                (2, 3, 1, Some("a | b | c".to_owned())),
                (3, 0, 0, None),
            ]
        );

        let scores = |ids: Vec<i32>| {
            block_on(db.read_with(move |conn| {
                Ok(tickets::table
                    .filter(tickets::id.eq_any(ids))
                    .select((
                        count_star(),
                        count(tickets::score).aggregate_distinct(),
                        min(tickets::score),
                        max(tickets::score),
                        sum(tickets::score),
                        total(tickets::score),
                        avg(tickets::score.cast::<Nullable<Double>>()),
                    ))
                    .get_result::<(
                        i64,
                        i64,
                        Option<i32>,
                        Option<i32>,
                        Option<i64>,
                        f64,
                        Option<f64>,
                    )>(conn)?)
            }))
            .unwrap()
        };
        assert_eq!(scores(vec![]), (0, 0, None, None, None, 0.0, None));
        assert_eq!(scores(vec![3, 4]), (2, 0, None, None, None, 0.0, None));
        assert_eq!(
            scores(vec![1, 2, 7]),
            (3, 1, Some(9), Some(9), Some(27), 27.0, Some(9.0))
        );
        assert_eq!(
            scores(vec![4, 5, 6]),
            (3, 2, Some(1), Some(9), Some(10), 10.0, Some(5.0))
        );
        block_on(db.close()).unwrap();
    }
}
