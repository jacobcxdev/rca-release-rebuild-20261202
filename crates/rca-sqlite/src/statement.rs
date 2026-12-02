//! Runs typed updates and deletes. RCA observes their effects rather than
//! asking the caller to declare them.

use diesel::{
    query_builder::{DeleteStatement, QueryFragment, QueryId, UpdateStatement},
    query_source::QuerySource,
    result::Error,
    sqlite::Sqlite,
};

use crate::{Database, WriteError};

/// Limits tracked statements to known Diesel mutation types.
mod sealed {
    /// Determines which statements can report an exact update.
    pub trait Kind {
        /// Only an UPDATE can qualify for row tracking.
        const UPDATE: bool;
    }
}

/// An ordinary typed Diesel UPDATE or DELETE returning its affected-row count.
///
/// Pass the expression to [`Database::execute_statement`]. Applications do not
/// implement this trait; use [`Database::write`] for other SQL or multiple statements.
pub trait DatabaseStatement:
    QueryFragment<Sqlite> + QueryId + sealed::Kind + Send + 'static
{
}
impl<Q> DatabaseStatement for Q where
    Q: QueryFragment<Sqlite> + QueryId + sealed::Kind + Send + 'static
{
}
impl<T: QuerySource, U, V> sealed::Kind for UpdateStatement<T, U, V> {
    const UPDATE: bool = true;
}
impl<T: QuerySource, U> sealed::Kind for DeleteStatement<T, U> {
    const UPDATE: bool = false;
}

impl Database {
    /// Executes a typed Diesel mutation once and returns its affected-row count.
    ///
    /// The statement runs in the writer's usual transaction. Diesel can reuse
    /// a prepared statement when the query allows it. Observations refresh
    /// broadly unless both connections can prove that a committed scalar
    /// UPDATE did not affect a particular result.
    /// DELETE and unrecognised UPDATE statements retain broad invalidation.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use rca_sqlite::diesel::{self, prelude::*};
    /// use rca_sqlite::{Database, WriteError};
    ///
    /// diesel::table! { cards(id) { id -> BigInt, title -> Text, } }
    ///
    /// async fn rename(db: &Database, id: i64, title: String)
    ///     -> Result<usize, WriteError<diesel::result::Error>>
    /// {
    ///     db.execute_statement(diesel::update(cards::table.find(id))
    ///         .set(cards::title.eq(title))).await
    /// }
    /// ```
    ///
    /// # Errors
    /// Returns the statement rejection or the owner's transaction error.
    pub async fn execute_statement<Q: DatabaseStatement>(
        &self,
        query: Q,
    ) -> Result<usize, WriteError<Error>> {
        self.workers.execute_statement(query).await
    }
}
