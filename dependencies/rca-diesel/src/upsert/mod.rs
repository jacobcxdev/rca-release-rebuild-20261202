// Modified for Rust Composable Architecture; see UPSTREAM.md.

//! SQLite upserts with `ON CONFLICT`.
//!
//! SQLite supports upserts from version 3.24.0. Start with
//! [`on_conflict`](crate::query_builder::InsertStatement::on_conflict) to name the unique columns,
//! or [`on_conflict_do_nothing`](crate::query_builder::InsertStatement::on_conflict_do_nothing) to skip any uniqueness conflict.
//!
//! In `INSERT ... SELECT ... ON CONFLICT`, SQLite can read `ON` as part of a join.
//! Include a `WHERE` clause, or use a boxed select: the SQLite renderer adds
//! `WHERE 1=1` to an unfiltered boxed select in this position.
//! See [SQLite's parsing note](https://sqlite.org/lang_upsert.html#parsing_ambiguity).
pub(crate) use self::on_conflict_extension::OnConflictHelper;
use crate::query_builder::upsert::on_conflict_actions::Excluded;

mod on_conflict_extension;

#[doc(inline)]
pub use self::on_conflict_extension::{
    DecoratableTarget, IncompleteDoUpdate, IncompleteOnConflict,
};
#[cfg(feature = "postgres_backend")]
pub use crate::pg::query_builder::on_constraint::*;

/// Refers to the proposed value of a column in an `ON CONFLICT DO UPDATE` clause.
pub fn excluded<T>(excluded: T) -> Excluded<T> {
    Excluded::new(excluded)
}

/// Reexports `excluded` as `values` for MySQL and MariaDB using
/// `VALUES(column)`, which MySQL deprecates but whose replacement requires MySQL 8.0.19.
#[cfg(any(feature = "mysql_backend", feature = "mariadb_backend"))]
pub use excluded as values;
