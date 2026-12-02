//! Opens local files and sends operations to their database workers.

use std::fmt;
use std::num::NonZeroUsize;
use std::path::Path;

use diesel::{SqliteConnection, migration::MigrationSource, sqlite::Sqlite};

use crate::connection::{Configure, Migration, Setup};
use crate::error::BoxError;
use crate::temporary::Location;
use crate::workers::Workers;
use crate::{Error, ReadResult, WriteError};

/// Describes an owned query that runs in one read transaction.
///
/// Store the parameters that affect the answer in the request. A fresh read
/// needs no equality or hashing.
///
/// # Examples
///
/// Select a typed Diesel column into its matching Rust type:
///
/// ```no_run
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::{ReadResult, Request};
///
/// diesel::table! { cards (id) { id -> Integer, } }
///
/// struct CardIds;
///
/// impl Request for CardIds {
///     type Output = Vec<i32>;
///
///     fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
///         Ok(cards::table.select(cards::id).order(cards::id).load(conn)?)
///     }
/// }
/// ```
///
/// The same projection cannot decode its SQL `Integer` column as a Rust `String`:
///
/// ```compile_fail,E0277
/// use rca_sqlite::diesel::{self, prelude::*};
/// use rca_sqlite::{ReadResult, Request};
/// # diesel::table! { cards (id) { id -> Integer, } }
/// # struct CardIds;
/// impl Request for CardIds {
///     type Output = Vec<String>;
///
///     fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
///         Ok(cards::table.select(cards::id).order(cards::id).load(conn)?)
///     }
/// }
/// ```
pub trait Request: Send + 'static {
    /// Owns the result after the transaction ends.
    type Output: Send + Sync + 'static;

    /// Reads the answer from this transaction's snapshot.
    ///
    /// # Errors
    /// Return a database error or an application error if the rows are not valid.
    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output>;

    /// Gives the registry a fetch that never hands the connection to application code.
    #[doc(hidden)]
    fn scoped_fetch(&self, _: crate::query::ScopeToken) -> Option<crate::query::ScopedFetch<Self>>
    where
        Self: Sized,
    {
        None
    }
}

/// Owns the connections and workers for one local database file.
///
/// Clones share the same workers. Opening the same file again creates a
/// separate owner. A callback must not wait for another operation on its owner.
#[derive(Clone)]
pub struct Database {
    /// Admits work and coordinates shutdown across handle clones.
    pub(crate) workers: Workers,
}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Database").finish_non_exhaustive()
    }
}

impl Database {
    /// Selects a local file without opening or creating it.
    pub fn builder(path: impl AsRef<Path>) -> DatabaseBuilder {
        DatabaseBuilder::new(Location::Path(path.as_ref().to_owned()))
    }

    /// Selects a new, isolated temporary file for a test or preview.
    ///
    /// Each open creates its own directory and uses the same SQLite settings,
    /// migrations, and workers as an application file. Like a named file, it
    /// has a writer and a read-only reader, not a read-only owner. Clones share one owner.
    /// Use [`Database::write`] to seed related rows in one transaction.
    ///
    /// Await [`Database::close`] to wait for both connections and removal of
    /// the directory. A live observation keeps the workers alive even after
    /// you drop every `Database` handle. A saved query result does not.
    /// Do not open independent owners on this private file. For a file
    /// that must survive close, supply its path to [`Database::builder`].
    /// If opening and directory removal both fail, inspect [`Error::cleanup_error`]
    /// separately from the opening error.
    pub fn temporary() -> DatabaseBuilder {
        DatabaseBuilder::new(Location::Temporary)
    }

    /// Opens an existing file without migrating its schema.
    ///
    /// # Errors
    /// Returns an error if the file does not exist or the connections cannot open.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::builder(path).open().await
    }

    /// Runs a fresh request without registering a subscription.
    ///
    /// # Errors
    /// Returns the query error, or an error if the owner cannot run the request.
    pub async fn read<R: Request>(&self, request: R) -> ReadResult<R::Output> {
        self.workers.read_request(request).await
    }

    /// Reads an owned result from a fresh database snapshot.
    ///
    /// The first database read fixes the snapshot for this transaction. Later
    /// reads in the transaction see the same data. Leave the connection and
    /// the transaction in place. A read submitted after a successful write
    /// sees that commit or a later one.
    ///
    /// # Examples
    ///
    /// Consume a Diesel row cursor inside the callback. Only the owned row leaves it.
    ///
    /// ```no_run
    /// use rca_sqlite::diesel::{self, connection::DefaultLoadingMode, prelude::*, sql_types::Integer};
    /// use rca_sqlite::{Database, ReadResult};
    ///
    /// async fn first_id(db: &Database) -> ReadResult<Option<i32>> {
    ///     db.read_with(|conn| {
    ///         let query = diesel::select(7_i32.into_sql::<Integer>());
    ///         let mut rows = query.load_iter::<i32, DefaultLoadingMode>(conn)?;
    ///         Ok(rows.next().transpose()?)
    ///     })
    ///     .await
    /// }
    /// ```
    ///
    /// The cursor itself cannot leave the callback. It borrows the connection
    /// and does not implement `Send`:
    ///
    /// ```compile_fail,E0277
    /// use rca_sqlite::diesel::{self, connection::DefaultLoadingMode, prelude::*, sql_types::Integer};
    /// use rca_sqlite::{Database, ReadResult};
    ///
    /// async fn keep_cursor(db: &Database) -> ReadResult<()> {
    ///     let _cursor = db.read_with(|conn| {
    ///         let query = diesel::select(7_i32.into_sql::<Integer>());
    ///         let rows = query.load_iter::<i32, DefaultLoadingMode>(conn)?;
    ///         Ok(rows)
    ///     }).await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Errors
    /// Returns an error if the callback, transaction, or worker fails.
    /// If the callback unwinds, this call returns [`WorkerLost`](crate::ErrorKind::WorkerLost).
    /// The owner rejects queued work, but a write already running can still commit.
    pub async fn read_with<T: Send + 'static>(
        &self,
        read: impl FnOnce(&mut SqliteConnection) -> ReadResult<T> + Send + 'static,
    ) -> ReadResult<T> {
        self.workers.read(read).await
    }

    /// Runs one write transaction and returns its value after commit.
    ///
    /// Once the writer accepts the callback, dropping the future cannot cancel
    /// the write. The owner never retries the callback.
    ///
    /// The owner controls the transaction and the writer's commit and rollback
    /// hooks. Do not replace the connection or these hooks. Use a Diesel savepoint for
    /// a nested write. If SQLite rolls back the outer transaction, later
    /// statements in this callback cannot commit independently.
    ///
    /// A `RETURNING` projection must decode into the declared Rust result.
    /// It describes the statement's row, not subsequent trigger effects:
    ///
    /// ```compile_fail,E0277
    /// use rca_sqlite::diesel::{self, prelude::*};
    /// diesel::table! { notes(id) { id -> Integer, } }
    /// fn remove(conn: &mut SqliteConnection) -> QueryResult<String> {
    ///     diesel::delete(notes::table).returning(notes::id).get_result(conn)
    /// }
    /// ```
    ///
    /// # Errors
    /// A successful rollback returns the callback's original error in [`WriteError::Rejected`].
    /// [`WriteError::Database`] means this write did not commit.
    /// If the callback unwinds or the owner cannot establish the outcome, this call returns
    /// [`WriteError::Indeterminate`]. The owner rejects further work.
    /// For a persistent file, check the stored data through an independent owner before retrying.
    pub async fn write<T: Send + 'static, E: Send + 'static>(
        &self,
        write: impl FnOnce(&mut SqliteConnection) -> Result<T, E> + Send + 'static,
    ) -> Result<T, WriteError<E>> {
        self.workers.write(write).await
    }

    /// Stops admissions across clones and waits for accepted writes and worker shutdown.
    ///
    /// Repeated calls wait for the same shutdown. Dropping a close future after
    /// shutdown starts does not stop cleanup.
    ///
    /// # Errors
    /// Returns an error if a worker fails, a callback tries to close its own
    /// database, or the operating system cannot start the cleanup thread.
    /// In the last case, accepted writes can still finish after this call returns.
    /// Returns [`ErrorKind::Cleanup`](crate::ErrorKind::Cleanup) if removal of an
    /// owned temporary directory fails.
    pub async fn close(&self) -> Result<(), Error> {
        self.workers.close().await
    }
}

/// Selects file creation, connection setup, and migration before opening a database.
#[must_use = "call open to apply the settings"]
pub struct DatabaseBuilder {
    /// Names the local database file without exposing the path in diagnostics.
    location: Location,
    /// Permits SQLite to create a missing file.
    create: bool,
    /// Configures each connection before its first application operation.
    setup: Setup,
    /// Later callbacks in registration order. A single callback needs no list allocation.
    additional_setup: Vec<Box<Configure>>,
    /// Checks and upgrades the installed application schema.
    migration: Option<Migration>,
    /// Applies a Diesel migration source instead of the application callback.
    named_migrations: Option<Migration>,
    /// Requires SQLite full-text search support.
    fts5: bool,
    /// Limits each worker's queue independently of work already in progress.
    capacity: usize,
}

impl fmt::Debug for DatabaseBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseBuilder")
            .field("create_if_missing", &self.create)
            .field("require_fts5", &self.fts5)
            .field("queue_capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl DatabaseBuilder {
    /// Sets the worker defaults. By default, only a temporary database may create its file.
    fn new(location: Location) -> Self {
        Self {
            create: matches!(location, Location::Temporary),
            location,
            setup: Setup::default(),
            additional_setup: Vec::new(),
            migration: None,
            named_migrations: None,
            fts5: false,
            // Bound unstarted work separately from the two running operations.
            capacity: 64,
        }
    }

    /// Permits creation of a missing file without replacing an existing one.
    pub const fn create_if_missing(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Requires SQLite's FTS5 full-text search module before open can succeed.
    pub const fn require_fts5(mut self, required: bool) -> Self {
        self.fts5 = required;
        self
    }

    /// Sets the number of operations that can wait in each worker's queue.
    /// The operation already running on that worker does not use a queue slot.
    pub const fn queue_capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.capacity = capacity.get();
        self
    }

    /// Registers application functions and collations on every connection.
    ///
    /// Each connection runs the callbacks in registration order.
    /// If a callback fails, `open` stops setup and returns a configuration error.
    ///
    /// This callback can retain access to the reader, so RCA cannot skip a
    /// query fetch based on which keys a write affected.
    ///
    /// The callback must preserve the owner's transaction and durability settings.
    /// Leave the writer's commit and rollback hooks to the owner.
    pub fn configure_connections<E>(
        mut self,
        setup: impl Fn(&mut SqliteConnection) -> Result<(), E> + Send + 'static,
    ) -> Self
    where
        E: Into<BoxError>,
    {
        let callback: Box<Configure> = Box::new(move |conn| setup(conn).map_err(Into::into));
        if self.setup.configure.is_some() {
            self.additional_setup.push(callback);
        } else {
            self.setup.configure = Some(callback);
        }
        self
    }

    /// Lets a database with dedicated connections skip reads after unrelated keyed updates.
    ///
    /// Use this only if your application controls both connections and all native
    /// extensions. If an extension replaces a built-in SQLite function or collation,
    /// keep normal reads. RCA installs callbacks that allow all operations. Do not use
    /// this setting as an access policy. If the builder runs custom connection
    /// setup, RCA keeps those callbacks and reads normally.
    ///
    /// Use [`crate::by_key`] for one stored field or [`crate::QueryFamily::tracked`]
    /// for a query that reads several tables. Submit the update with
    /// [`Database::execute_statement`]. Other requests and writes still work without tracking.
    pub const fn track_keyed_updates(mut self) -> Self {
        self.setup.track_keyed_updates = true;
        self
    }

    /// Sets the host's writer-policy installer. The last installer wins.
    ///
    /// Use this only when the host owns the writer's native configuration.
    /// If the builder has custom connection setup, a migration, or a writer
    /// TEMP schema, RCA does not call the installer and does not track writes.
    /// Otherwise RCA calls it before accepting writes. A reader-only TEMP
    /// schema does not prevent installation. An arbitrary write callback
    /// revokes future tracking.
    pub fn install_writer_policy(
        mut self,
        install: impl FnOnce(crate::WriterPolicySlot<'_>) + Send + 'static,
    ) -> Self {
        self.setup.writer_policy = Some(Box::new(install));
        self
    }

    /// Sets the installer to run before the reader starts work. The last installer wins.
    ///
    /// Use this only where your application already installs SQLite's entire
    /// reader authorizer. Calling a slot installer replaces any incumbent
    /// authorizer; never use it to wrap or discover an unknown installation.
    /// Doing nothing leaves all existing policies and ordinary reads intact.
    /// Opening fails if combined with custom connection or reader TEMP setup.
    pub fn install_reader_policy(
        mut self,
        install: impl FnOnce(crate::ReaderPolicySlot<'_>) + Send + 'static,
    ) -> Self {
        self.setup.reader_policy = Some(Box::new(install));
        self
    }

    /// Installs the reader's temporary schema after migration and before admitting queries.
    ///
    /// Supply trusted SQL, such as `CREATE TEMP VIEW`, not user input or
    /// transaction control. The main file stays read-only. The reader can write
    /// its TEMP schema during this batch; it is query-only afterwards. To verify
    /// a view's projection at open, include a `SELECT ... LIMIT 0` from it.
    /// Each call replaces the previous reader batch.
    ///
    /// A typed Diesel projection must match the requested Rust row type.
    /// An integer ID in the declared view cannot be loaded as a string:
    ///
    /// ```compile_fail,E0277
    /// use rca_sqlite::diesel::{self, prelude::*};
    /// diesel::table! { temp.open_notes(id) { id -> Integer, } }
    /// fn ids(conn: &mut SqliteConnection) -> QueryResult<Vec<String>> {
    ///     open_notes::table.select(open_notes::id).load(conn)
    /// }
    /// ```
    pub fn reader_temp_schema(mut self, sql: impl Into<String>) -> Self {
        self.setup.temp.reader = sql.into();
        self
    }

    /// Installs temporary writer views and triggers after migrations commit.
    ///
    /// Supply trusted TEMP schema SQL without transaction control. Each call
    /// replaces the previous writer batch. TEMP triggers see only this owner's
    /// writes. For rules that every writer must follow, create persistent
    /// triggers in a migration instead. A setup failure fails the open but
    /// does not undo a migration that already committed.
    pub fn writer_temp_schema(mut self, sql: impl Into<String>) -> Self {
        self.setup.temp.writer = sql.into();
        self
    }

    /// Runs the application's migration in one immediate write transaction.
    ///
    /// Read the installed version inside the callback. Reject unknown newer
    /// versions there. Return success only after all upgrade steps succeed.
    /// Repeated calls replace the callback. Do not combine this method with
    /// [`migrations`](Self::migrations).
    pub fn migrate<E>(
        mut self,
        migrate: impl FnOnce(&mut SqliteConnection) -> Result<(), E> + Send + 'static,
    ) -> Self
    where
        E: Into<BoxError>,
    {
        self.migration = Some(Box::new(move |conn| migrate(conn).map_err(Into::into)));
        self
    }

    /// Applies pending Diesel migrations in ascending version order before opening the reader.
    ///
    /// Supply a Diesel migration source, such as one produced by
    /// [`embed_migrations!`](crate::diesel_migrations::embed_migrations!). The writer locks the file before
    /// reading the installed versions. All pending steps and their Diesel history
    /// entries commit together. An ordinary failure rolls back the whole upgrade.
    /// Do not run transaction control in migration SQL, or rely on disabling foreign
    /// keys within the transaction. Run steps that need an offline upgrade separately.
    ///
    /// Opening refuses duplicate versions, an installed history that is not a prefix
    /// of this source, and pending steps marked `run_in_transaction = false`. Versions
    /// are Diesel's identifiers, not checksums of the SQL or proof of the installed
    /// schema. Keep applied migrations unchanged and append new versions. After
    /// opening, inspect the recorded identifiers with [`Database::read_with`] and
    /// `SELECT version FROM main.__diesel_schema_migrations ORDER BY version`.
    ///
    /// Repeated calls replace the source. Combining this method with
    /// [`migrate`](Self::migrate) returns an error on open.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use rca_sqlite::diesel_migrations::FileBasedMigrations;
    /// use rca_sqlite::Database;
    ///
    /// # async fn open() -> Result<(), Box<dyn std::error::Error>> {
    /// let source = FileBasedMigrations::from_path("migrations")?;
    /// let db = Database::builder("notes.sqlite")
    ///     .create_if_missing(true)
    ///     .migrations(source)
    ///     .open().await?;
    /// # db.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn migrations(mut self, source: impl MigrationSource<Sqlite> + Send + 'static) -> Self {
        self.named_migrations = Some(Box::new(move |conn| {
            crate::migrations::apply(conn, &source)
        }));
        self
    }

    /// Opens both connections and completes migration before returning the owner.
    ///
    /// # Errors
    /// Returns an error if SQLite, connection setup, migration, or worker startup fails.
    pub async fn open(mut self) -> Result<Database, Error> {
        if self.setup.reader_policy.is_some()
            && (self.setup.configure.is_some() || !self.setup.temp.reader.is_empty())
        {
            return Err(Error::caused(
                crate::Operation::Configure,
                crate::ErrorKind::Configuration,
                "a dedicated reader policy cannot replace ordinary reader setup".into(),
            ));
        }
        let migration = match (self.migration, self.named_migrations) {
            (Some(_), Some(_)) => {
                return Err(Error::migration_rejection(
                    "choose either a migration callback or a Diesel migration source".into(),
                    None,
                ));
            }
            (callback, source) => callback.or(source),
        };
        if !self.additional_setup.is_empty() {
            let first = self.setup.configure.take();
            self.setup.configure = Some(Box::new(move |conn| {
                first
                    .iter()
                    .chain(&self.additional_setup)
                    .try_for_each(|callback| callback(conn))
            }));
        }
        let workers = Workers::open(
            self.location,
            self.create,
            self.setup,
            migration,
            self.fts5,
            self.capacity,
        )
        .await?;
        Ok(Database { workers })
    }
}
