//! Binds rows of application data as a read-only SQLite relation.

use std::{fmt, marker::PhantomData};

use diesel::{
    QueryResult,
    query_builder::{AstPass, Query, QueryFragment, QueryId, SelectQuery},
    query_dsl::RunQueryDslSupport,
    serialize::ToSql,
    sql_types::HasSqlType,
    sqlite::Sqlite,
};

/// Selects a slice of Rust tuples as typed, bound SQLite rows.
///
/// Declare one Diesel SQL type per tuple field (one to 32). Loading the query
/// directly returns positional rows. To filter, order, or project named fields,
/// give the source a name with [`cte`](super::cte) and use Diesel's query DSL.
/// An empty slice is an active query returning no rows; a row of NULLs is one
/// row. SQLite's ordinary parameter limit applies to the complete statement.
///
/// # Examples
///
/// ```
/// use rca_sqlite::diesel::{self, prelude::*, sql_types::{Integer, Text}};
/// use rca_sqlite::relational::{Values, cte};
/// diesel::view! { choices { rank -> Integer, label -> Text, } }
///
/// # fn load(conn: &mut SqliteConnection) -> QueryResult<Vec<String>> {
/// let rows = [(2, "second"), (1, "first")];
/// let choices = cte(choices::view, Values::<(Integer, Text), _>::new(&rows));
/// choices.apply(choices::view.order(choices::rank).select(choices::label)).load(conn)
/// # }
/// ```
///
/// A row cannot omit a declared field or bind a string as an integer:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{prelude::*, sql_types::{Integer, Text}};
/// use rca_sqlite::relational::Values;
/// fn wrong_width(conn: &mut SqliteConnection) {
///     let _ = Values::<(Integer, Text), _>::new(&[(1_i32,)]).load::<(i32, String)>(conn);
/// }
/// ```
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{prelude::*, sql_types::Integer};
/// use rca_sqlite::relational::Values;
/// fn wrong_type(conn: &mut SqliteConnection) {
///     let _ = Values::<(Integer,), _>::new(&[("one",)]).load::<(i32,)>(conn);
/// }
/// ```
#[must_use]
pub struct Values<'a, ST, Row> {
    /// Data stays borrowed through Diesel's render and bind passes.
    rows: &'a [Row],
    /// Declared SQL types, in the same positional order as the Rust fields.
    types: PhantomData<fn() -> ST>,
}

impl<'a, ST, Row> Values<'a, ST, Row> {
    /// Borrows the rows without copying, serialising, or executing them.
    pub const fn new(rows: &'a [Row]) -> Self {
        Self {
            rows,
            types: PhantomData,
        }
    }

    /// Writes nonempty rows. The caller decides if the row count is fixed.
    pub(crate) fn write_rows(
        rows: impl Iterator<Item = QueryResult<&'a Row>>,
        mut pass: AstPass<'_, 'a, Sqlite>,
    ) -> QueryResult<()>
    where
        Row: BindRow<ST>,
    {
        pass.push_sql("VALUES ");
        for (i, row) in rows.enumerate() {
            let row = row?;
            if i != 0 {
                pass.push_sql(",");
            }
            pass.push_sql("(");
            row.bind(pass.reborrow())?;
            pass.push_sql(")");
        }
        Ok(())
    }
}

impl<ST, Row> fmt::Debug for Values<'_, ST, Row> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Values")
            .field("len", &self.rows.len())
            .finish_non_exhaustive()
    }
}

impl<ST, Row> QueryId for Values<'_, ST, Row> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<ST, Row: BindRow<ST>> Query for Values<'_, ST, Row> {
    type SqlType = ST;
}

impl<ST, Row: BindRow<ST>> SelectQuery for Values<'_, ST, Row> {
    type SqlType = ST;
}

impl<ST, Row> RunQueryDslSupport for Values<'_, ST, Row> {}

impl<ST, Row: BindRow<ST>> QueryFragment<Sqlite> for Values<'_, ST, Row> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        // The statement shape varies with the number of rows, not the Rust type.
        pass.unsafe_to_cache_prepared();
        if self.rows.is_empty() {
            pass.push_sql("SELECT NULL");
            for _ in 1..Row::WIDTH {
                pass.push_sql(",NULL");
            }
            pass.push_sql(" WHERE 0");
        } else {
            return Values::<ST, Row>::write_rows(self.rows.iter().map(Ok), pass);
        }
        Ok(())
    }
}

/// Only tuple fields that support the declared SQLite type become parameters.
pub(crate) trait BindRow<ST> {
    /// Preserves the output width even if there is no first row.
    const WIDTH: usize;
    /// Binds the fields from left to right, without relying on Rust's memory layout.
    fn bind<'b>(&'b self, out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()>;
}

/// SQLite accepts a flat list of heterogeneous parameters in each VALUES row.
macro_rules! bind_rows {
    (($S:ident $V:ident $v:ident) $(($T:ident $W:ident $w:ident))*) => {
        impl<$S, $V, $($T, $W,)*> BindRow<($S, $($T,)*)> for ($V, $($W,)*)
        where
            Sqlite: HasSqlType<$S> $(+ HasSqlType<$T>)*,
            $V: ToSql<$S, Sqlite>,
            $($W: ToSql<$T, Sqlite>,)*
        {
            const WIDTH: usize = [stringify!($S), $(stringify!($T),)*].len();
            fn bind<'b>(&'b self, mut out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
                let ($v, $($w,)*) = self;
                out.push_bind_param::<$S, _>($v)?;
                $(out.push_sql(","); out.push_bind_param::<$T, _>($w)?;)*
                Ok(())
            }
        }
        bind_rows!($(($T $W $w))*);
    };
    () => {};
}

bind_rows!(
    (S0 V0 v0) (S1 V1 v1) (S2 V2 v2) (S3 V3 v3) (S4 V4 v4) (S5 V5 v5) (S6 V6 v6) (S7 V7 v7)
    (S8 V8 v8) (S9 V9 v9) (S10 V10 v10) (S11 V11 v11) (S12 V12 v12) (S13 V13 v13) (S14 V14 v14) (S15 V15 v15)
    (S16 V16 v16) (S17 V17 v17) (S18 V18 v18) (S19 V19 v19) (S20 V20 v20) (S21 V21 v21) (S22 V22 v22) (S23 V23 v23)
    (S24 V24 v24) (S25 V25 v25) (S26 V26 v26) (S27 V27 v27) (S28 V28 v28) (S29 V29 v29) (S30 V30 v30) (S31 V31 v31)
);
