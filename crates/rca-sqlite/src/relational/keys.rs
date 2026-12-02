//! Matches a primary key or a chosen tuple of expressions against bound values.

use std::fmt;

use diesel::{
    Expression, QueryResult, Table,
    expression::{AppearsOnTable, NonAggregate, SelectableExpression, ValidGrouping},
    query_builder::{AstPass, QueryFragment, QueryId},
    sql_types::{Bool, Nullable},
    sqlite::Sqlite,
};

use super::{Values, values::BindRow};

/// Matches any complete composite primary key in a borrowed slice.
///
/// The table supplies the columns and their order. Missing keys do not match,
/// and repeated keys do not repeat rows. An empty slice matches no rows.
/// Call `order` on a read if the result needs a particular order.
/// Use Diesel's `eq_any` for a single-column primary key.
///
/// SQLite compares each row as a tuple, not as independent sets of columns.
/// The statement binds one parameter per key part. SQLite's parameter limit
/// applies to the whole statement. As with SQL `IN`, a comparison involving
/// NULL can return NULL. A filter keeps only true results.
///
/// # Examples
///
/// ```
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::relational::key_in;
/// diesel::table! { bins (shelf, slot) { shelf -> Integer, slot -> Integer, count -> Integer, } }
///
/// # fn clear(conn: &mut SqliteConnection) -> QueryResult<usize> {
/// let selected = [(2, 1), (1, 4)];
/// diesel::update(bins::table.filter(key_in(bins::table, &selected)))
///     .set(bins::count.eq(0)).execute(conn)
/// # }
/// ```
///
/// Each tuple must match the width and SQL types of the primary key:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::relational::key_in;
/// diesel::table! { bins (shelf, slot) { shelf -> Integer, slot -> Integer, } }
/// fn wrong(conn: &mut SqliteConnection) -> QueryResult<Vec<(i32, i32)>> {
///     bins::table.filter(key_in(bins::table, &[(2, "wrong")])).load(conn)
/// }
/// ```
#[must_use]
pub fn key_in<T: Table + Copy, R>(table: T, keys: &[R]) -> KeySet<'_, T::PrimaryKey, R> {
    KeySet {
        columns: table.primary_key(),
        rows: keys,
    }
}

/// Matches a tuple of SQLite expressions against complete rows of bound values.
///
/// Use this when the caller knows a different key from the table's primary key.
/// Use [`key_in`] when the table should supply its primary-key columns for you.
/// Supply values in the same order and with the same SQL types as the expressions.
/// An empty slice matches nothing, without evaluating the expressions.
/// Repeated input rows do not repeat results.
/// As with SQL `IN`, a comparison involving NULL can return NULL.
///
/// # Examples
///
/// A record has a local integer ID, but the caller knows its catalogue and code:
///
/// ```
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::relational::row_in;
/// diesel::table! { records (id) { id -> Integer, catalogue -> Text, code -> Text, } }
///
/// # fn ids(conn: &mut SqliteConnection) -> QueryResult<Vec<i32>> {
/// let wanted = [("books", "12"), ("maps", "14")];
/// records::table.filter(row_in((records::catalogue, records::code), &wanted))
///     .select(records::id).order(records::id).load(conn)
/// # }
/// ```
///
/// The expressions must describe individual rows, not whole groups:
///
/// ```compile_fail
/// use rca_sqlite::diesel::dsl::count_star;
/// use rca_sqlite::relational::row_in;
/// let counts = [(3_i64,)];
/// let _ = row_in((count_star(),), &counts);
/// ```
#[must_use]
pub fn row_in<K: Expression + NonAggregate, R>(columns: K, rows: &[R]) -> KeySet<'_, K, R> {
    KeySet { columns, rows }
}

/// A SQLite membership predicate built by [`key_in`] or [`row_in`].
pub struct KeySet<'a, K: Expression, R> {
    /// Expressions in the order used by the input rows.
    columns: K,
    /// Bound values, in the same order as the expressions.
    rows: &'a [R],
}

impl<K: Expression, R> fmt::Debug for KeySet<'_, K, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeySet")
            .field("len", &self.rows.len())
            .finish_non_exhaustive()
    }
}

impl<K: Expression, R> QueryId for KeySet<'_, K, R> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<K: Expression, R> Expression for KeySet<'_, K, R> {
    type SqlType = Nullable<Bool>;
}

impl<K: AppearsOnTable<QS>, R, QS> AppearsOnTable<QS> for KeySet<'_, K, R> {}
impl<K: SelectableExpression<QS>, R, QS> SelectableExpression<QS> for KeySet<'_, K, R> {}
impl<K: Expression + ValidGrouping<GB>, R, GB> ValidGrouping<GB> for KeySet<'_, K, R> {
    type IsAggregate = K::IsAggregate;
}

impl<K: Expression + QueryFragment<Sqlite>, R> QueryFragment<Sqlite> for KeySet<'_, K, R>
where
    R: BindRow<K::SqlType>,
{
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        match self.rows {
            // NOT 1 folds to false in a filter without naming a column in ORDER BY.
            [] => pass.push_sql("(NOT 1)"),
            rows => {
                pass.push_sql("((");
                self.columns.walk_ast(pass.reborrow())?;
                if let [key] = rows {
                    // A single equality can use an index without a VALUES subquery.
                    pass.push_sql(") = (");
                    key.bind(pass.reborrow())?;
                } else {
                    // Unlike the empty and singleton forms, this SQL varies with every batch size.
                    pass.unsafe_to_cache_prepared();
                    pass.push_sql(") IN (");
                    Values::<K::SqlType, R>::write_rows(rows.iter().map(Ok), pass.reborrow())?;
                }
                pass.push_sql("))");
            }
        }
        Ok(())
    }
}
