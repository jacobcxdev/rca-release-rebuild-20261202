//! Checks a transaction whose query contains a number the application's codec cannot store.

use diesel::{
    prelude::*,
    result::Error::SerializationError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::Integer,
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::{
    Fragment, WriteError,
    relational::{Values, cte, recursive},
};

use super::{candidates, jobs, queue, selected, stored, visits};

diesel::allow_tables_to_appear_in_same_query!(jobs, visits);

/// The application accepts unsigned input but uses signed 32-bit IDs on disk.
#[derive(Debug)]
struct Incoming(u32);

impl ToSql<Integer, Sqlite> for Incoming {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        out.set_value(i32::try_from(self.0)?);
        Ok(IsNull::No)
    }
}

/// The storage error must survive every query wrapper.
fn assert_overflow(error: WriteError<diesel::result::Error>) {
    assert!(matches!(
        error, WriteError::Rejected(SerializationError(cause))
        if cause.is::<std::num::TryFromIntError>()
    ));
}

#[test]
fn a_rejected_seed_cannot_delete_rows_through_a_recursive_query() {
    let (_dir, db, oracle, _) = queue();
    let purge = |start: u32| {
        block_on(db.write(move |conn| {
            let input = Fragment::<Integer>::new("").bind::<Integer, _>(Incoming(start), "");
            let sum = Fragment::<Integer>::new("")
                .expression(input, " + ")
                .bind::<Integer, _>(1_i32, " + ")
                .expression(1_i32.into_sql::<Integer>(), "");
            let seed = diesel::select((sum,));
            let next = candidates::table
                .filter(candidates::id.lt(4))
                .select((candidates::id + 1,));
            let ids = recursive(candidates::table, seed, next).then(cte(
                selected::table,
                candidates::table.select((candidates::id,)),
            ));
            let preview = format!("{ids:?}");
            assert!(preview.contains("Ctes") && !preview.contains(&u32::MAX.to_string()));
            let delete = diesel::delete(
                jobs::table.filter(jobs::id.eq_any(selected::table.select(selected::id))),
            );
            let statement = ids.apply(delete);
            let preview = format!("{statement:?}");
            assert!(preview.contains("With") && !preview.contains(&u32::MAX.to_string()));
            statement.execute(conn)
        }))
    };

    assert_overflow(purge(u32::MAX).unwrap_err());
    assert_eq!(stored(&oracle, "SELECT id FROM removed"), [0_i32; 0]);
    assert_eq!(
        stored(&oracle, "SELECT id FROM jobs ORDER BY id"),
        [1, 2, 3, 4, 99]
    );

    assert_eq!(purge(1).unwrap(), 2);
    assert_eq!(
        stored(&oracle, "SELECT id FROM removed ORDER BY id"),
        [3, 4]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn a_bad_field_in_a_later_values_row_rejects_the_whole_statement() {
    let (_dir, db, oracle, _) = queue();
    let purge = |key, depth| {
        block_on(db.write(move |conn| {
            let rows = [(Incoming(1), Incoming(2)), (Incoming(key), Incoming(depth))];
            let input = Values::<(Integer, Integer), _>::new(&rows);
            let preview = format!("{input:?}");
            assert!(preview.contains("len: 2") && !preview.contains(&u32::MAX.to_string()));
            let targets = visits::table
                .filter(visits::depth.gt(0))
                .select(visits::node);
            cte(visits::table, input)
                .apply(diesel::delete(jobs::table.filter(jobs::id.eq_any(targets))))
                .execute(conn)
        }))
    };

    for (key, depth) in [(u32::MAX, 1), (3, u32::MAX)] {
        assert_overflow(purge(key, depth).unwrap_err());
        assert_eq!(stored(&oracle, "SELECT id FROM removed"), [0_i32; 0]);
        assert_eq!(
            stored(&oracle, "SELECT id FROM jobs ORDER BY id"),
            [1, 2, 3, 4, 99]
        );
    }
    assert_eq!(purge(3, 1).unwrap(), 2);
    assert_eq!(
        stored(&oracle, "SELECT id FROM removed ORDER BY id"),
        [1, 3]
    );
    block_on(db.close()).unwrap();
}
