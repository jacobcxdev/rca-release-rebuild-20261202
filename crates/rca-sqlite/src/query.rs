//! Defines reusable requests with explicit parameters and ordinary Diesel queries.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use diesel::SqliteConnection;

use crate::{ReadResult, Request};

mod reader;
pub(crate) use reader::PassMemo;
#[doc(inline)]
pub use reader::{QueryReader, ReadQuery};

/// Only this crate may select a fetch that keeps the reader connection private.
#[derive(Debug)]
pub struct ScopeToken(());

impl ScopeToken {
    /// Identifies calls from the database owner.
    pub(crate) const NEW: Self = Self(());
}

/// Runs the same scoped request that supplied this function.
pub type ScopedFetch<R> = fn(&R, &mut QueryReader<'_>) -> ReadResult<<R as Request>::Output>;

/// Builds requests from one query routine and its typed parameters.
///
/// Keep the family with the application client, or declare it once with
/// [`std::sync::LazyLock`]. Binding parameters does not allocate another
/// family. On one database, observations share SQL when both the family and
/// the parameters compare equal. Cloning a family preserves its identity;
/// constructing another family creates a distinct identity, even with the
/// same function.
///
/// Use ordinary Diesel operations in the routine: `load` for all rows,
/// `first` for a required row, or `first(...).optional()` for an optional
/// row. Order a first-row query explicitly or select by a key. A nullable
/// projection of an optional row has type `Option<Option<T>>`.
///
/// # Examples
///
/// ```
/// use std::sync::LazyLock;
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::{Database, QueryFamily, ReadResult};
///
/// diesel::table! {
///     cards (id) { id -> Integer, list_id -> Integer, title -> Text, }
/// }
///
/// static TITLES: LazyLock<QueryFamily<i32, Vec<String>>> = LazyLock::new(|| {
///     QueryFamily::new(|list_id, db| {
///         Ok(cards::table.filter(cards::list_id.eq(*list_id))
///             .order(cards::id).select(cards::title).load(db)?)
///     })
/// });
///
/// # async fn example(db: &Database) -> ReadResult<()> {
/// let current = db.read(TITLES.bind(3)).await?;
/// let changes = db.observe(TITLES.bind(3)).await?;
/// # Ok(())
/// # }
/// ```
///
/// Pass values that change the result as parameters, not captured variables:
///
/// ```compile_fail,E0308
/// use rca_sqlite::QueryFamily;
/// let offset = 4;
/// let query = QueryFamily::<i32, i32>::new(|id, _db| Ok(*id + offset));
/// ```
pub struct QueryFamily<P, T> {
    /// The allocation identifies the family, independent of compiler function merging.
    routine: Arc<Routine<P, T>>,
}

/// A query reads all of its non-database inputs from the owned parameters.
enum Routine<P, T> {
    /// An ordinary fetch may use all Diesel connection APIs.
    Plain(fn(&P, &mut SqliteConnection) -> ReadResult<T>),
    /// The fetch can run queries but cannot access the connection itself.
    Tracked(fn(&P, &mut QueryReader<'_>) -> ReadResult<T>),
}

impl<P, T> QueryFamily<P, T> {
    /// Creates a distinct family from a function or non-capturing closure.
    ///
    /// Include every input that can change the answer in the parameters'
    /// equality and hash. Do not read mutable application settings behind
    /// the family's back; bind their values explicitly.
    #[must_use]
    pub fn new(routine: fn(&P, &mut SqliteConnection) -> ReadResult<T>) -> Self {
        Self {
            routine: Arc::new(Routine::Plain(routine)),
        }
    }

    /// Creates a family whose live results can skip unrelated writes.
    ///
    /// Read through the supplied [`QueryReader`]. Later statements can depend on
    /// earlier results in the same snapshot. RCA records what each statement
    /// reads when the connection supports it; otherwise it refreshes normally.
    /// The result must depend only on the bound parameters and the database.
    /// In particular, do not read the clock, files, or mutable Rust state.
    /// Use [`Self::new`] when the fetch needs the full Diesel connection.
    ///
    /// # Examples
    ///
    /// Read a board's current list, then fetch that list's titles in the same snapshot:
    ///
    /// ```
    /// use rca_sqlite::diesel::{self, prelude::*};
    /// use rca_sqlite::QueryFamily;
    ///
    /// diesel::table! { boards (id) { id -> Integer, list_id -> Integer, } }
    /// diesel::table! { cards (id) { id -> Integer, list_id -> Integer, title -> Text, } }
    ///
    /// let titles = QueryFamily::tracked(|board: &i32, db| {
    ///     let list: i32 = db.one(boards::table.find(*board).select(boards::list_id))?;
    ///     db.load::<String>(cards::table.filter(cards::list_id.eq(list))
    ///         .order(cards::id).select(cards::title))
    /// });
    /// let request = titles.bind(1);
    /// ```
    #[must_use]
    pub fn tracked(routine: fn(&P, &mut QueryReader<'_>) -> ReadResult<T>) -> Self {
        Self {
            routine: Arc::new(Routine::Tracked(routine)),
        }
    }

    /// Binds owned parameters for a fresh read, observation, or live field.
    #[must_use]
    pub fn bind(&self, params: P) -> impl Request<Output = T> + Eq + Hash + fmt::Debug + use<P, T>
    where
        P: Eq + Hash + Send + 'static,
        T: Send + Sync + 'static,
    {
        Bound {
            routine: Arc::clone(&self.routine),
            params,
        }
    }
}

impl<P, T> Clone for QueryFamily<P, T> {
    fn clone(&self) -> Self {
        Self {
            routine: Arc::clone(&self.routine),
        }
    }
}

impl<P, T> fmt::Debug for QueryFamily<P, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryFamily").finish_non_exhaustive()
    }
}

/// Carries both parts of the request key to the database worker.
struct Bound<P, T> {
    /// Keeps the family's identity live until the last binding drops.
    routine: Arc<Routine<P, T>>,
    /// Holds every application-supplied value used by the routine.
    params: P,
}

impl<P: PartialEq, T> PartialEq for Bound<P, T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.routine, &other.routine) && self.params == other.params
    }
}

impl<P: Eq, T> Eq for Bound<P, T> {}

impl<P: Hash, T> Hash for Bound<P, T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.routine).hash(state);
        self.params.hash(state);
    }
}

impl<P, T> fmt::Debug for Bound<P, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundQuery").finish_non_exhaustive()
    }
}

impl<P: Send + 'static, T: Send + Sync + 'static> Request for Bound<P, T> {
    type Output = T;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<T> {
        self.run(&mut QueryReader::new(conn, None))
    }

    fn scoped_fetch(&self, _: ScopeToken) -> Option<ScopedFetch<Self>> {
        matches!(*self.routine, Routine::Tracked(_)).then_some(Self::run)
    }
}

impl<P, T> Bound<P, T> {
    /// Runs the bound routine; only tracked families supply this method to the registry.
    fn run(&self, reader: &mut QueryReader<'_>) -> ReadResult<T> {
        match *self.routine {
            Routine::Plain(fetch) => fetch(&self.params, reader.conn),
            Routine::Tracked(fetch) => fetch(&self.params, reader),
        }
    }
}
