//! Builds typed SQLite queries from Diesel relations and Rust tuples.
//!
//! Use [`key_in`] to match several composite primary keys in a read or write.
//! Use [`row_in`] when the values must match a different set of columns.
//! Use [`Values`] to make rows of Rust data available inside a query.
//!
//! Declare the result columns with an unqualified Diesel `table!` or `view!`.
//! A common table expression (CTE) gives that relation a value for one statement;
//! it does not create a database table. Select the complete declared SQL tuple
//! in order. For a one-column declaration, select `(col,)`. The definition
//! uses the declaration's actual SQL names, not names inferred from computed
//! expressions. Those names must be distinct: SQLite treats ASCII letters
//! such as `a` and `A` as equal. Use the relation's ordinary Diesel fields in
//! later queries.
//! Each CTE declaration can have up to 32 columns. Its SQL types are checked,
//! not the meanings of two same-typed columns. Include the declaration when
//! executing a query that references it; Diesel cannot check that scope.
//!
//! ```
//! use rca_sqlite::diesel::{self, prelude::*};
//! use rca_sqlite::relational::cte;
//!
//! diesel::table! { tasks (id) { id -> Integer, score -> Integer, } }
//! diesel::view! { ranked { id -> Integer, doubled -> Integer, } }
//!
//! # fn scores(db: &mut SqliteConnection, minimum: i32) -> QueryResult<Vec<i32>> {
//! let ranks = cte(ranked::view, tasks::table.select((tasks::id, tasks::score * 2)));
//! ranks.apply(ranked::view.filter(ranked::doubled.ge(minimum))
//!     .order(ranked::id).select(ranked::doubled)).load(db)
//! # }
//! ```
//!
//! A text projection cannot define an integer column, and a consumer cannot
//! select an undeclared column:
//!
//! ```compile_fail,E0271
//! use rca_sqlite::diesel::{self, prelude::*, expression::IntoSql, sql_types::Text};
//! use rca_sqlite::relational::cte;
//! diesel::table! { ranked (id) { id -> Integer, } }
//! let bad = cte(ranked::table, diesel::select(("wrong".into_sql::<Text>(),)));
//! ```
//!
//! ```compile_fail,E0425
//! use rca_sqlite::diesel::{self, prelude::*};
//! use rca_sqlite::relational::cte;
//! diesel::table! { tasks (id) { id -> Integer, } }
//! diesel::table! { ranked (id) { id -> Integer, } }
//! let ranks = cte(ranked::table, tasks::table.select((tasks::id,)));
//! let query = ranks.apply(ranked::table.select(ranked::score));
//! ```
//!
//! Build the consuming statement before calling [`Ctes::apply`]. Apply a
//! filter to a write if it should affect only selected rows: naming a CTE
//! does **not** restrict a delete or update. To disable an operation, keep it
//! outside SQL (for example, with `Option`) and do not submit it. A valid
//! CTE that returns zero rows still executes the consuming statement.

#![doc = include_str!("relations_sets.md")]

mod keys;
mod values;

#[cfg(test)]
mod tests;

#[doc(inline)]
pub use keys::{KeySet, key_in, row_in};
#[doc(inline)]
pub use values::Values;

use std::fmt;

use diesel::{
    Expression, QueryResult,
    query_builder::{AstPass, Query, QueryFragment, QueryId, SelectQuery},
    query_dsl::RunQueryDslSupport,
    query_source::{QueryRelation, QueryRelationField},
    sqlite::Sqlite,
};

/// Starts a list of common table expressions with one typed projection.
#[must_use]
pub fn cte<R, Q>(relation: R, source: Q) -> Ctes<Definition<R, Q>>
where
    R: QueryRelation,
    Q: SelectQuery<SqlType = <R::AllColumns as Expression>::SqlType>,
{
    Ctes(Definition { relation, source })
}

/// Defines a recursive relation from a typed seed and a `UNION ALL` step.
///
/// Give the step a termination condition, especially if the data can contain
/// cycles. Each arm must produce the declared column types and order. The
/// recursive step references the declared relation directly.
#[must_use]
pub fn recursive<R, S, N>(relation: R, seed: S, step: N) -> Ctes<Definition<R, Recursive<S, N>>>
where
    R: QueryRelation,
    S: SelectQuery<SqlType = <R::AllColumns as Expression>::SqlType>,
    N: SelectQuery<SqlType = S::SqlType>,
{
    Ctes(Definition {
        relation,
        source: Recursive { seed, step },
    })
}

/// Defines a recursive relation that visits each distinct result row once.
///
/// Use this for a graph walk when different edges can reach the same node.
/// Include only the node key if revisiting a node must stop the walk.
/// A depth column makes visits at different depths distinct.
#[must_use]
pub fn recursive_union<R, S, N>(
    relation: R,
    seed: S,
    step: N,
) -> Ctes<Definition<R, Recursive<S, N, true>>>
where
    R: QueryRelation,
    S: SelectQuery<SqlType = <R::AllColumns as Expression>::SqlType>,
    N: SelectQuery<SqlType = S::SqlType>,
{
    Ctes(Definition {
        relation,
        source: Recursive { seed, step },
    })
}

/// Holds at least one CTE before attaching the consuming statement.
pub struct Ctes<D>(
    /// Carries definitions in SQL declaration order.
    D,
);

impl<D> Ctes<D> {
    /// Adds subsequent definitions that may read previously defined relations.
    #[must_use]
    pub fn then<N>(self, next: Ctes<N>) -> Ctes<(D, N)> {
        Ctes((self.0, next.0))
    }

    /// Attaches a read or write, retaining its filters and SQL result type.
    #[must_use]
    pub fn apply<B>(self, statement: B) -> With<D, B> {
        With {
            definitions: self.0,
            statement,
        }
    }
}

impl<D> fmt::Debug for Ctes<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctes").finish_non_exhaustive()
    }
}

/// Executes a Diesel statement with its preceding CTE definitions.
#[derive(QueryId)]
pub struct With<D, B> {
    /// Carries definitions in SQL declaration order.
    definitions: D,
    /// The caller's final read, insert, update, or delete.
    statement: B,
}

impl<D, B> fmt::Debug for With<D, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("With").finish_non_exhaustive()
    }
}

impl<D, B: Query> Query for With<D, B> {
    type SqlType = B::SqlType;
}

impl<D, B: SelectQuery> SelectQuery for With<D, B> {
    type SqlType = B::SqlType;
}

impl<D, B> RunQueryDslSupport for With<D, B> {}

impl<D: Definitions, B: QueryFragment<Sqlite>> QueryFragment<Sqlite> for With<D, B> {
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        // SQLite accepts RECURSIVE for ordinary definitions as well.
        pass.push_sql("WITH RECURSIVE ");
        self.definitions.write(pass.reborrow())?;
        pass.push_sql(" ");
        self.statement.walk_ast(pass)
    }
}

/// Sets a relation's column names independently of the source expressions.
#[doc(hidden)]
#[derive(QueryId)]
pub struct Definition<R, Q> {
    /// Supplies the schema's SQL relation name and ordered columns.
    relation: R,
    /// Contains the typed query and its bindings.
    source: Q,
}

impl<R, Q> fmt::Debug for Definition<R, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Definition").finish_non_exhaustive()
    }
}

/// Writes an always-present definition list without probing whether each arm emits SQL.
trait Definitions {
    /// Emits the ordered declarations once per Diesel AST pass.
    fn write<'b>(&'b self, out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()>;
}

impl<D: Definitions, N: Definitions> Definitions for (D, N) {
    fn write<'b>(&'b self, mut out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        self.0.write(out.reborrow())?;
        out.push_sql(", ");
        self.1.write(out)
    }
}

impl<R, Q> Definitions for Definition<R, Q>
where
    R: QueryRelation + QueryFragment<Sqlite>,
    R::AllColumns: ColumnNames,
    Q: QueryFragment<Sqlite>,
{
    fn write<'b>(&'b self, mut out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        self.relation.walk_ast(out.reborrow())?;
        out.push_sql("(");
        R::AllColumns::write(&mut out)?;
        out.push_sql(") AS (");
        self.source.walk_ast(out.reborrow())?;
        out.push_sql(")");
        Ok(())
    }
}

/// Emits the seed and step without wrapping the caller's recursive reference in a subquery.
#[doc(hidden)]
#[derive(QueryId)]
pub struct Recursive<S, N, const DISTINCT: bool = false> {
    /// Produces the first rows without referring to the recursive relation.
    seed: S,
    /// Produces the next rows from the current ones.
    step: N,
}

impl<S, N, const DISTINCT: bool> fmt::Debug for Recursive<S, N, DISTINCT> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recursive").finish_non_exhaustive()
    }
}

impl<S: QueryFragment<Sqlite>, N: QueryFragment<Sqlite>, const DISTINCT: bool> QueryFragment<Sqlite>
    for Recursive<S, N, DISTINCT>
{
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        self.seed.walk_ast(pass.reborrow())?;
        pass.push_sql(if DISTINCT { " UNION " } else { " UNION ALL " });
        self.step.walk_ast(pass)
    }
}

/// Extracts unqualified column names from the same ordered tuple Diesel type-checks.
trait ColumnNames {
    /// The database spellings, including any Diesel `sql_name` overrides.
    const NAMES: &'static [&'static str];

    /// Finds ambiguous fields at compile time, so valid queries pay no scanning cost.
    const DUPLICATE: Option<&'static str> = 'check: {
        let names = Self::NAMES;
        let mut next = 1;
        while next < names.len() {
            let mut previous = 0;
            while previous < next {
                if names[next].eq_ignore_ascii_case(names[previous]) {
                    break 'check Some(names[next]);
                }
                previous += 1;
            }
            next += 1;
        }
        None
    };

    /// Refuses a header that SQLite would silently rename before the statement runs.
    fn write(out: &mut AstPass<'_, '_, Sqlite>) -> QueryResult<()> {
        if let Some(name) = Self::DUPLICATE {
            return Err(diesel::result::Error::QueryBuilderError(
                format!("duplicate CTE column name: {name}").into(),
            ));
        }
        Self::NAMES
            .iter()
            .enumerate()
            .try_for_each(|(index, name)| {
                if index != 0 {
                    out.push_sql(", ");
                }
                out.push_identifier(name)
            })
    }
}

/// Covers projection widths up to Diesel's default 32-column table support.
macro_rules! column_names {
    ($head:ident $(, $tail:ident)*) => {
        impl<$head: QueryRelationField, $($tail: QueryRelationField,)*> ColumnNames for ($head, $($tail,)*) {
            const NAMES: &'static [&'static str] = &[$head::NAME, $($tail::NAME,)*];
        }
        column_names!($($tail),*);
    };
    () => {};
}
column_names!(
    A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD,
    AE, AF
);
