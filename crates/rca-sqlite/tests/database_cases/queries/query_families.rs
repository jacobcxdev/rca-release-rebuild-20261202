//! Exercises reusable Diesel requests and their identity on a real database.

use std::sync::Arc;

use diesel::{connection::SimpleConnection, prelude::*, sql_types::Integer};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, LiveField, QueryFamily, QueryState, ReadResult};

use crate::{Checked, Reading};

diesel::table! {
    samples(id) {
        id -> Integer,
        position -> Integer,
        title -> Text,
        value -> Nullable<Integer>,
    }
}

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("samples.sqlite"))
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE samples(id INTEGER PRIMARY KEY, position INTEGER NOT NULL,
                                          title TEXT NOT NULL, value);
                     INSERT INTO samples VALUES
                        (7,20,'second',NULL),(11,10,'first',4),(19,30,'third','bad');",
                )
            })
            .open(),
    )
    .unwrap();
    (dir, db)
}

#[test]
fn typed_queries_distinguish_ordered_first_specific_keys_and_missing_rows() {
    let (_dir, db) = database();
    let first = QueryFamily::new(|limit: &i32, conn| {
        Ok(samples::table
            .filter(samples::position.le(*limit))
            .order(samples::position)
            .select(samples::id)
            .first::<i32>(conn)?)
    });
    assert_eq!(block_on(db.read(first.bind(20))).unwrap(), 11);

    let title = QueryFamily::new(|key: &i32, conn| {
        Ok(samples::table
            .find(*key)
            .select(samples::title)
            .first::<String>(conn)?)
    });
    assert_eq!(block_on(db.read(title.bind(7))).unwrap(), "second");
    assert_eq!(
        block_on(db.read(title.bind(99))).unwrap_err().kind(),
        ErrorKind::NotFound
    );

    let optional = QueryFamily::new(|key: &i32, conn| {
        Ok(samples::table
            .find(*key)
            .select(samples::value)
            .first::<Option<i32>>(conn)
            .optional()?)
    });
    assert_eq!(block_on(db.read(optional.bind(99))).unwrap(), None);
    assert_eq!(block_on(db.read(optional.bind(7))).unwrap(), Some(None));
    assert_eq!(block_on(db.read(optional.bind(11))).unwrap(), Some(Some(4)));

    let mut selected = block_on(db.observe(optional.bind(99))).unwrap();
    assert_eq!(*ready(block_on(selected.next()).unwrap()), None);
    for (change, expected) in [
        (
            "INSERT INTO samples VALUES (99,40,'selected',NULL)",
            Some(None),
        ),
        ("UPDATE samples SET value=8 WHERE id=99", Some(Some(8))),
        ("DELETE FROM samples WHERE id=99", None),
    ] {
        let state = crate::next_after(&mut selected, || {
            block_on(db.write(move |conn| conn.batch_execute(change))).unwrap();
        });
        assert_eq!(*ready(state), expected);
    }

    let count = QueryFamily::<String, i64>::new(|title, conn| {
        Ok(samples::table
            .filter(samples::title.eq(title.as_str()))
            .count()
            .get_result(conn)?)
    });
    let private_title = "unpublished appointment";
    let missing = count.bind(private_title.to_owned());
    let total =
        QueryFamily::<(), i64>::new(|(), conn| Ok(samples::table.count().get_result(conn)?));
    // Describing a family must not disclose its routine or arguments. Two
    // different queries have the same family diagnostic and different answers.
    let description = format!("{count:?}");
    assert!(description.contains("QueryFamily"));
    assert_eq!(description, format!("{total:?}"));
    let bound = format!("{missing:?}");
    assert!(!bound.contains(private_title));
    assert_ne!(description, bound);
    assert_eq!(block_on(db.read(missing)).unwrap(), 0);
    assert_eq!(block_on(db.read(total.bind(()))).unwrap(), 3);
    assert_eq!(
        block_on(db.read(count.bind("first".to_owned()))).unwrap(),
        1
    );
    block_on(db.close()).unwrap();
}

#[test]
fn a_scalar_default_handles_only_absence_not_null_decoding_or_sql_errors() {
    let (_dir, db) = database();
    let value = QueryFamily::new(|key: &i32, conn| {
        let row = diesel::sql_query("SELECT value FROM samples WHERE id=?")
            .bind::<Integer, _>(*key)
            .get_result::<Reading>(conn)
            .optional()?;
        Ok(row.map_or(Some(Checked(-1)), |reading| reading.value))
    });
    assert_eq!(
        block_on(db.read(value.bind(99))).unwrap(),
        Some(Checked(-1))
    );
    assert_eq!(block_on(db.read(value.bind(7))).unwrap(), None);
    assert_eq!(block_on(db.read(value.bind(11))).unwrap(), Some(Checked(4)));
    assert_eq!(
        block_on(db.read(value.bind(19))).unwrap_err().kind(),
        ErrorKind::Query
    );
    block_on(db.write(|conn| conn.batch_execute("DROP TABLE samples"))).unwrap();
    assert_eq!(
        block_on(db.read(value.bind(99))).unwrap_err().kind(),
        ErrorKind::Query
    );
    block_on(db.close()).unwrap();
}

fn ready<T>(state: QueryState<T>) -> Arc<T> {
    match state {
        QueryState::Ready(result) => result,
        other => panic!("expected ready rows, received {other:?}"),
    }
}

#[test]
fn typed_projections_share_only_the_same_family_and_bound_inputs() {
    let (_dir, db) = database();
    let ascending = |limit: &i32, conn: &mut SqliteConnection| -> ReadResult<Vec<(i32, String)>> {
        Ok(samples::table
            .filter(samples::position.le(*limit))
            .order(samples::position)
            .select((samples::id, samples::title))
            .load(conn)?)
    };
    let names = QueryFamily::new(ascending);
    let separate = QueryFamily::new(ascending);
    // A hash table need not compare keys from different buckets. Callers can
    // also compare their saved selections directly, even for the same routine.
    assert_ne!(names.bind(20), separate.bind(20));
    let reverse = QueryFamily::new(|limit: &i32, conn| {
        Ok(samples::table
            .filter(samples::position.le(*limit))
            .order(samples::position.desc())
            .select((samples::id, samples::title))
            .load::<(i32, String)>(conn)?)
    });

    let first = block_on(db.observe(names.bind(20))).unwrap();
    let rows = ready(first.snapshot());
    assert_eq!(*rows, [(11, "first".to_owned()), (7, "second".to_owned())]);
    let copy = names.clone();
    let field = LiveField::new();
    let reader = field.reader();
    assert!(block_on(field.replace(&db, copy.bind(20))));
    assert!(Arc::ptr_eq(&rows, &reader.value().unwrap()));
    // The different key yields the same rows. It must still use a distinct registration.
    let other_key = block_on(db.observe(names.bind(21))).unwrap();
    let other_rows = ready(other_key.snapshot());
    assert_eq!(*other_rows, *rows);
    assert!(!Arc::ptr_eq(&rows, &other_rows));
    let other_family = block_on(db.observe(separate.bind(20))).unwrap();
    let independent = ready(other_family.snapshot());
    assert_eq!(*independent, *rows);
    assert!(!Arc::ptr_eq(&rows, &independent));

    assert!(block_on(field.replace(&db, reverse.bind(20))));
    assert_eq!(
        *reader.value().unwrap(),
        [(7, "second".to_owned()), (11, "first".to_owned())]
    );
    assert!(block_on(field.replace(&db, names.bind(0))));
    assert!(reader.value().unwrap().is_empty());
    block_on(db.close()).unwrap();
}
