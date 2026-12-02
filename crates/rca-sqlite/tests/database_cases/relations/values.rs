//! Reads application tuples positionally and by a reordered, joined projection.

use diesel::{
    prelude::*,
    sql_types::{BigInt, Integer, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{
    Database,
    relational::{Values, cte},
};
use rusqlite::Connection;

diesel::table! {
    proposed(key) {
        key -> BigInt,
        first -> Integer,
        second -> Integer,
        #[sql_name = "input note"]
        note -> Nullable<Text>,
    }
}

diesel::table! {
    weights(key) {
        key -> BigInt,
        adjusted -> BigInt,
    }
}

diesel::allow_tables_to_appear_in_same_query!(proposed, weights);

#[derive(Debug, PartialEq, Eq, Queryable)]
struct Ranked {
    /// The result deliberately selects the second integer before the first.
    scores: (i32, i32),
    adjusted: i64,
    note: Option<String>,
}

#[test]
fn bound_values_keep_field_identity_through_a_named_join_and_reordering() {
    type Inputs = (BigInt, Integer, Integer, Nullable<Text>);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("weights.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE weights(key INTEGER PRIMARY KEY, weight INTEGER NOT NULL,
              adjusted INTEGER GENERATED ALWAYS AS (key+weight) STORED);
         INSERT INTO weights(key,weight) VALUES(5000000001,4),(5000000002,9),(5000000003,16),
                                               (5000000005,25);",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let rows = [
        (5_000_000_001_i64, 4, 49, Some("filtered")),
        (5_000_000_002, 92, 58, None),
        (5_000_000_003, 73, 67, Some("O'Brien; ?")),
        (5_000_000_004, 81, 99, Some("missing key")),
        (5_000_000_005, 12, 98, Some("filtered by name")),
    ];
    let (mut positional, named) = block_on(db.read_with(move |conn| {
        let positional =
            Values::<Inputs, _>::new(&rows).load::<(i64, i32, i32, Option<String>)>(conn)?;
        // Diesel exposes the declared columns as a typed tuple as well as by name.
        let positions = proposed::all_columns;
        let query = proposed::table
            .inner_join(weights::table.on(weights::key.eq(proposed::key)))
            .filter(positions.2.ge(50))
            .filter(proposed::first.gt(20))
            .order(proposed::second.desc())
            .select((
                (positions.2, positions.1),
                weights::adjusted,
                proposed::note,
            ));
        let named = cte(proposed::table, Values::<Inputs, _>::new(&rows))
            .apply(query)
            .load::<Ranked>(conn)?;
        Ok((positional, named))
    }))
    .unwrap();
    // Standalone VALUES does not promise an order. The named query above does.
    positional.sort_unstable_by_key(|row| row.0);
    assert_eq!(
        positional,
        rows.map(|(id, a, b, note)| (id, a, b, note.map(str::to_owned)))
    );
    assert_eq!(
        named,
        [
            Ranked {
                scores: (67, 73),
                adjusted: 5_000_000_019,
                note: Some("O'Brien; ?".into())
            },
            Ranked {
                scores: (58, 92),
                adjusted: 5_000_000_011,
                note: None
            },
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn an_empty_source_is_not_one_row_of_nulls() {
    let db = block_on(Database::temporary().open()).unwrap();
    let (empty, one) = block_on(db.read_with(|conn| {
        type Fields = (Nullable<Integer>, Nullable<Text>);
        let rows = [(None::<i32>, None::<&str>)];
        let empty =
            Values::<Fields, _>::new(&rows[..0]).load::<(Option<i32>, Option<String>)>(conn)?;
        let one = Values::<Fields, _>::new(&rows).load::<(Option<i32>, Option<String>)>(conn)?;
        Ok((empty, one))
    }))
    .unwrap();
    assert_eq!(empty.first(), None);
    assert_eq!(one, [(None, None)]);
    block_on(db.close()).unwrap();
}
