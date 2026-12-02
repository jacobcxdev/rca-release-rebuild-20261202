//! Exercises join presence, predicate placement, and portable SQLite NULL ordering.

use diesel::{
    connection::{InstrumentationEvent, SimpleConnection},
    prelude::*,
    sql_types::{Bool, Integer, Nullable},
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::{Database, FieldState, LiveField, QueryFamily};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

diesel::table! {
    panels(id) {
        id -> Integer,
        group_id -> Integer,
    }
}

diesel::table! {
    pins(id) {
        id -> Integer,
        group_id -> Integer,
        weight -> Nullable<Integer>,
        removed -> Bool,
    }
}

diesel::allow_tables_to_appear_in_same_query!(panels, pins);

fn fixture() -> Database {
    block_on(Database::temporary().migrate(|conn| {
        conn.batch_execute(
            "CREATE TABLE panels(id INTEGER PRIMARY KEY, group_id INTEGER NOT NULL);
             CREATE TABLE pins(id INTEGER PRIMARY KEY, group_id INTEGER NOT NULL, weight INTEGER, removed BOOLEAN NOT NULL);
             INSERT INTO panels VALUES (1,10),(2,10),(3,20),(4,40);
             INSERT INTO pins VALUES (11,10,NULL,0),(12,10,7,0),(13,20,4,1),
                                     (14,30,9,0),(15,30,7,0),(16,30,NULL,0);",
        )
    }).open()).unwrap()
}

#[test]
fn an_inactive_join_skips_the_statement_but_an_empty_right_side_preserves_parents() {
    let db = fixture();
    let selects = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&selects);
    block_on(db.read_with(move |conn| {
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if let InstrumentationEvent::FinishQuery {
                query, error: None, ..
            } = event
            {
                let sql = query.to_string();
                if sql.starts_with("SELECT") && sql.contains("panels") {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        Ok(())
    }))
    .unwrap();
    let joined = QueryFamily::new(|pin: &i32, conn| {
        Ok(panels::table
            .left_join(pins::table.on(pins::group_id.eq(panels::group_id).and(pins::id.eq(*pin))))
            .select((panels::id, pins::id.nullable()))
            .order(panels::id)
            .load::<(i32, Option<i32>)>(conn)?)
    });
    let field = LiveField::new();
    let reader = field.reader();
    let select = |pin| match pin {
        Some(id) => assert!(block_on(field.replace(&db, joined.bind(id)))),
        None => field.clear(),
    };
    select(None);
    assert!(matches!(reader.snapshot(), FieldState::Idle));
    assert_eq!(selects.load(Ordering::Relaxed), 0);
    select(Some(99));
    assert_eq!(
        *reader.value().unwrap(),
        [(1, None), (2, None), (3, None), (4, None)]
    );
    assert_eq!(selects.load(Ordering::Relaxed), 1);
    select(Some(12));
    assert_eq!(
        *reader.value().unwrap(),
        [(1, Some(12)), (2, Some(12)), (3, None), (4, None)]
    );
    select(None);
    assert!(matches!(reader.snapshot(), FieldState::Idle));
    assert_eq!(selects.load(Ordering::Relaxed), 2);
    block_on(db.close()).unwrap();
}

#[derive(Queryable, Selectable, Debug, PartialEq, Eq)]
#[diesel(table_name = pins)]
struct Pin {
    id: i32,
    weight: Option<i32>,
}

#[test]
fn an_on_predicate_preserves_a_parent_with_only_removed_children() {
    let db = fixture();
    let (joined, filtered, peers) = block_on(db.read_with(|conn| {
        let same_group = pins::group_id.eq(panels::group_id);
        let joined = panels::table
            .left_join(pins::table.on(same_group.and(pins::removed.eq(false))))
            .order_by((panels::id, pins::id))
            .select((
                panels::id,
                Option::<Pin>::as_select(),
                (pins::weight + 1).nullable(),
            ))
            .load::<(i32, Option<Pin>, Option<i32>)>(conn)?;
        // Moving the same condition outside the join also rejects its NULL-extended rows.
        let filtered = panels::table
            .left_join(pins::table.on(same_group))
            .filter(pins::removed.eq(false))
            .order_by((panels::id, pins::id))
            .select((panels::id, pins::id.nullable()))
            .load::<(i32, Option<i32>)>(conn)?;
        let peer = diesel::alias!(self::panels as peer);
        let peers = panels::table
            .inner_join(
                peer.on(peer
                    .field(panels::group_id)
                    .eq(panels::group_id)
                    .and(peer.field(panels::id).gt(panels::id))),
            )
            .select((panels::id, peer.field(panels::id)))
            .order_by((panels::id, peer.field(panels::id)))
            .load::<(i32, i32)>(conn)?;
        Ok((joined, filtered, peers))
    }))
    .unwrap();
    assert_eq!(
        joined,
        [
            (
                1,
                Some(Pin {
                    id: 11,
                    weight: None
                }),
                None
            ),
            (
                1,
                Some(Pin {
                    id: 12,
                    weight: Some(7)
                }),
                Some(8)
            ),
            (
                2,
                Some(Pin {
                    id: 11,
                    weight: None
                }),
                None
            ),
            (
                2,
                Some(Pin {
                    id: 12,
                    weight: Some(7)
                }),
                Some(8)
            ),
            (3, None, None),
            (4, None, None),
        ]
    );
    assert_eq!(
        filtered,
        [(1, Some(11)), (1, Some(12)), (2, Some(11)), (2, Some(12))]
    );
    assert_eq!(peers, [(1, 2)]);
    block_on(db.close()).unwrap();
}

#[derive(QueryableByName)]
struct Sides {
    #[diesel(sql_type = Nullable<Integer>)]
    panel: Option<i32>,
    #[diesel(sql_type = Nullable<Integer>)]
    pin: Option<i32>,
}

#[test]
fn bound_right_and_full_joins_keep_unmatched_rows_and_duplicate_pairs() {
    let db = fixture();
    // SQLite supports both joins. These are fixed SQL statements with a bound
    // filter, not claims of corresponding typed Diesel join operators.
    let sides = |sql: &'static str| {
        block_on(db.read_with(move |conn| {
            Ok(diesel::sql_query(sql)
                .bind::<Bool, _>(false)
                .load::<Sides>(conn)?
                .into_iter()
                .map(|r| (r.panel, r.pin))
                .collect::<Vec<_>>())
        }))
        .unwrap()
    };
    let right = sides(
        "SELECT p.id AS panel,c.id AS pin FROM panels p
         RIGHT JOIN (SELECT * FROM pins WHERE removed = ?) c ON p.group_id=c.group_id
         ORDER BY p.id,c.id",
    );
    let full = sides(
        "SELECT p.id AS panel,c.id AS pin FROM panels p
         FULL JOIN (SELECT * FROM pins WHERE removed = ?) c ON p.group_id=c.group_id
         ORDER BY p.id,c.id",
    );
    let expected = [
        (None, Some(14)),
        (None, Some(15)),
        (None, Some(16)),
        (Some(1), Some(11)),
        (Some(1), Some(12)),
        (Some(2), Some(11)),
        (Some(2), Some(12)),
    ];
    assert_eq!(right, expected);
    let mut both = expected.to_vec();
    both.extend([(Some(3), None), (Some(4), None)]);
    assert_eq!(full, both);
    // The last RIGHT JOIN preserves pin 15, which did not survive the first
    // LEFT JOIN, but it does not preserve panels 3 and 4 from that first join.
    let chain = sides(
        "WITH chosen AS (SELECT id FROM pins WHERE removed=? AND weight=7)
         SELECT p.id AS panel,chosen.id AS pin FROM panels p
         LEFT JOIN pins c ON p.group_id=c.group_id RIGHT JOIN chosen ON c.id=chosen.id
         ORDER BY p.id,chosen.id",
    );
    assert_eq!(
        chain,
        [(None, Some(15)), (Some(1), Some(12)), (Some(2), Some(12))]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn null_placement_and_direction_are_independent_and_ties_use_row_identity() {
    let db = fixture();
    let ordered = |nulls_first, descending| {
        block_on(db.read_with(move |conn| {
            let query = pins::table.select(pins::id).into_boxed::<Sqlite>();
            let query = if nulls_first {
                query.order(pins::weight.is_not_null())
            } else {
                query.order(pins::weight.is_null())
            };
            let query = if descending {
                query.then_order_by(pins::weight.desc())
            } else {
                query.then_order_by(pins::weight.asc())
            };
            Ok(query.then_order_by(pins::id.desc()).load::<i32>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(ordered(true, false), [16, 11, 13, 15, 12, 14]);
    assert_eq!(ordered(false, false), [13, 15, 12, 14, 16, 11]);
    assert_eq!(ordered(true, true), [16, 11, 14, 15, 12, 13]);
    assert_eq!(ordered(false, true), [14, 15, 12, 13, 16, 11]);
    let replaced = block_on(db.read_with(|conn| {
        Ok(pins::table
            .order(pins::weight.desc())
            .order(pins::id.asc())
            .select(pins::id)
            .load::<i32>(conn)?)
    }))
    .unwrap();
    assert_eq!(replaced, [11, 12, 13, 14, 15, 16]);
    block_on(db.close()).unwrap();
}
