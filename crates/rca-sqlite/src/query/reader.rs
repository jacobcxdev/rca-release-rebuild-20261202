//! Runs typed selects without handing the reader connection to application code.

use std::{any::TypeId, cell::RefCell, fmt};

use diesel::query_builder::{AsQuery, AstPass, Query, QueryFragment, QueryId, SelectQuery};
use diesel::query_dsl::{LoadQuery, RunQueryDslSupport};
use diesel::sqlite::Sqlite;
use diesel::{QueryResult, RunQueryDsl, SqliteConnection};

use crate::custody::ReadRegion;
use crate::{ReadResult, ReaderPolicyReceipt};

/// Reads typed Diesel queries in one snapshot. When RCA can identify every
/// table the queries read, a live result can skip writes to other tables.
///
/// [`QueryFamily::tracked`](super::QueryFamily::tracked) supplies this reader.
/// Pass a select to [`load`](Self::load) for all rows, or to [`one`](Self::one)
/// for its first row. Bind values in the Diesel expression as usual.
/// The reader does not expose Diesel's connection or its batch execution API:
///
/// ```compile_fail,E0599
/// use rca_sqlite::diesel::connection::SimpleConnection;
/// use rca_sqlite::QueryReader;
/// fn change_reader(db: &mut QueryReader<'_>) {
///     db.batch_execute("PRAGMA query_only=OFF").unwrap();
/// }
/// ```
pub struct QueryReader<'a> {
    /// The routine can borrow the reader, but cannot borrow the underlying connection.
    pub(super) conn: &'a mut SqliteConnection,
    /// Supervises every statement, even after a read could not prove its inputs.
    policy: Option<&'a ReaderPolicyReceipt>,
    /// Present only during one continuously verified reader pass.
    pass: Option<(&'a PassMemo, u32)>,
    /// Keeps an unknown input from being erased by a later successful read.
    reads: Inputs,
}

/// Distinguishes the start of a fetch from a fetch whose complete inputs are unknown.
enum Inputs {
    /// No statement has executed yet.
    Empty,
    /// Every statement so far supplied a complete region.
    Known(ReadRegion),
    /// At least one statement failed or used an unsupported input.
    Unknown,
}

/// Remembers the last static statement in this reader pass, never its answer or bind values.
#[derive(Default)]
pub(crate) struct PassMemo(RefCell<Option<(TypeId, u32, ReadRegion)>>);

impl PassMemo {
    /// A restarted pass must record its input set again, even at the same numeric epoch.
    pub(crate) fn clear(&self) {
        self.0.replace(None);
    }
}

impl fmt::Debug for QueryReader<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryReader").finish_non_exhaustive()
    }
}

impl<'a> QueryReader<'a> {
    /// Starts one fetch, with a recorder only when the registry owns the connection policy.
    pub(crate) fn new(
        conn: &'a mut SqliteConnection,
        policy: Option<&'a ReaderPolicyReceipt>,
    ) -> Self {
        Self {
            conn,
            policy,
            pass: None,
            reads: Inputs::Empty,
        }
    }

    /// Shares statement inputs with the other fetches in the same confirmed cut.
    pub(crate) fn with_pass(
        conn: &'a mut SqliteConnection,
        policy: &'a ReaderPolicyReceipt,
        memo: &'a PassMemo,
        epoch: u32,
    ) -> Self {
        Self {
            pass: Some((memo, epoch)),
            ..Self::new(conn, Some(policy))
        }
    }

    /// Returns no reusable information if any read was unknown or no statement ran.
    pub(crate) fn into_region(self) -> Option<ReadRegion> {
        match self.reads {
            Inputs::Known(region) => Some(region),
            Inputs::Empty | Inputs::Unknown => None,
        }
    }

    /// Returns all rows from a typed Diesel select.
    ///
    /// # Errors
    /// Returns the database error if SQLite rejects the query or a row cannot be decoded.
    pub fn load<'query, T>(&mut self, query: impl ReadQuery<'query, T>) -> ReadResult<Vec<T>> {
        query.rows(self)
    }

    /// Returns the first row from a typed select, without loading the remaining rows.
    ///
    /// Select by a key or specify an order when the first row matters.
    ///
    /// # Errors
    /// Returns [`NotFound`](crate::ErrorKind::NotFound) for an empty result, or the database
    /// error if SQLite rejects the query or the row cannot be decoded.
    pub fn one<'query, T>(&mut self, query: impl ReadQuery<'query, T>) -> ReadResult<T> {
        query.first_row(self)
    }

    /// Keeps a failed or unknown statement broad even if the caller catches its error.
    fn read<T>(
        &mut self,
        id: Option<TypeId>,
        fetch: impl FnOnce(&mut SqliteConnection, bool) -> ReadResult<T>,
    ) -> ReadResult<T> {
        let Some(policy) = self.policy.filter(|policy| policy.active()) else {
            self.reads = Inputs::Unknown;
            return fetch(self.conn, false);
        };
        let previous = std::mem::replace(&mut self.reads, Inputs::Unknown);
        let slot = self.pass.and_then(|(memo, epoch)| {
            let prior = memo.0.take();
            Some((memo, epoch, id?, prior))
        });
        let (value, observed) = if let Some((memo, epoch, id, prior)) = slot {
            let cached = prior
                .and_then(|(old, cut, reads)| (old == id && cut == epoch).then_some((cut, reads)));
            let fresh = cached.is_none();
            let (value, observed) =
                policy.record_or_reuse(self.conn, cached, |conn| fetch(conn, fresh))?;
            if let Some(observed) = &observed {
                // Record the actual snapshot. Reuse checks the caller's epoch and
                // requires active custody; a revoked receipt can never use this entry.
                memo.0.replace(
                    crate::connection::pinned_epoch(self.conn)
                        .map(|cut| (id, cut, observed.clone())),
                );
            }
            (value, observed)
        } else {
            policy.record_read(self.conn, |conn| fetch(conn, true))?
        };
        self.reads = match (previous, observed) {
            (Inputs::Known(mut previous), Some(observed)) => {
                previous.union(observed);
                Inputs::Known(previous)
            }
            (Inputs::Empty, Some(observed)) => Inputs::Known(observed),
            _ => Inputs::Unknown,
        };
        Ok(value)
    }
}

/// A typed Diesel select that RCA can prepare and decode without a user-provided loader.
pub trait ReadQuery<'query, T>: sealed::Load<'query, T> {}

impl<'query, Q, T> ReadQuery<'query, T> for Q where Q: sealed::Load<'query, T> {}

/// Keeps query execution under RCA's control even for an application-defined Diesel fragment.
mod sealed {
    use super::{
        AsQuery, LoadQuery, QueryFragment, QueryId, QueryReader, ReadResult, RunQueryDsl,
        ScopedSelect, SelectQuery, Sqlite, SqliteConnection,
    };

    /// Executes only the crate-owned wrapper's Diesel loader, never a supplied `LoadQuery`.
    pub trait Load<'query, T> {
        /// Loads every result from this select.
        fn rows(self, reader: &mut QueryReader<'_>) -> ReadResult<Vec<T>>;
        /// Loads the first result from this select.
        fn first_row(self, reader: &mut QueryReader<'_>) -> ReadResult<T>;
    }

    impl<'query, Q, T> Load<'query, T> for Q
    where
        Q: AsQuery,
        Q::Query: SelectQuery + QueryFragment<Sqlite> + QueryId,
        ScopedSelect<Q::Query, true>: LoadQuery<'query, SqliteConnection, T>,
        ScopedSelect<Q::Query, false>: LoadQuery<'query, SqliteConnection, T>,
    {
        fn rows(self, reader: &mut QueryReader<'_>) -> ReadResult<Vec<T>> {
            let query = self.as_query();
            let id = reader.pass.and_then(|_| cache_id(&query));
            reader.read(id, |conn, record| {
                Ok(if record {
                    ScopedSelect::<_, true>(query).load(conn)?
                } else {
                    ScopedSelect::<_, false>(query).load(conn)?
                })
            })
        }

        fn first_row(self, reader: &mut QueryReader<'_>) -> ReadResult<T> {
            let query = self.as_query();
            let id = reader.pass.and_then(|_| cache_id(&query));
            reader.read(id, |conn, record| {
                Ok(if record {
                    ScopedSelect::<_, true>(query).get_result(conn)?
                } else {
                    ScopedSelect::<_, false>(query).get_result(conn)?
                })
            })
        }
    }

    /// Uses the same type identity and cache-safety decision as Diesel.
    fn cache_id<Q: QueryId + QueryFragment<Sqlite>>(query: &Q) -> Option<std::any::TypeId> {
        let id = Q::query_id()?;
        matches!(query.is_safe_to_cache_prepared(&Sqlite), Ok(true)).then_some(id)
    }
}

/// Keeps the original SQL and binds, forcing a fresh prepare only when recording reads.
struct ScopedSelect<Q, const RECORD: bool>(Q);

impl<Q: Query, const RECORD: bool> Query for ScopedSelect<Q, RECORD> {
    type SqlType = Q::SqlType;
}

impl<Q: QueryId, const RECORD: bool> QueryId for ScopedSelect<Q, RECORD> {
    type QueryId = Q::QueryId;
    const HAS_STATIC_QUERY_ID: bool = !RECORD && Q::HAS_STATIC_QUERY_ID;
    const IS_WINDOW_FUNCTION: bool = Q::IS_WINDOW_FUNCTION;

    fn query_id() -> Option<TypeId> {
        if RECORD { None } else { Q::query_id() }
    }
}

impl<Q, const RECORD: bool> RunQueryDslSupport for ScopedSelect<Q, RECORD> {}

impl<Q: QueryFragment<Sqlite>, const RECORD: bool> QueryFragment<Sqlite>
    for ScopedSelect<Q, RECORD>
{
    fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        if RECORD {
            pass.unsafe_to_cache_prepared();
        }
        self.0.walk_ast(pass)
    }
}

#[cfg(test)]
mod tests;
