// Modified for Rust Composable Architecture; see UPSTREAM.md.

use std::sync::Arc;

use diesel::migration::{
    Migration, MigrationMetadata, MigrationName, MigrationSource, MigrationVersion,
};
use diesel::{Connection, QueryResult};

use crate::MigrationError;

/// Registers Rust migrations for a particular connection type.
///
/// Register an up callback, a [`RustMigration`] with an optional down callback,
/// or a custom [`TypedMigration`]. Give each migration a unique version.
///
/// # Examples
///
/// This migration inserts a row; its down callback removes that row. Enable
/// the `sqlite` feature on `rca-diesel` for this example.
///
/// ```
/// use diesel::{connection::SimpleConnection, dsl::sql, prelude::*, sql_types::{BigInt, Text}};
/// use diesel_migrations::{MigrationHarness, RustMigration, RustMigrationSource};
///
/// # fn main() -> diesel::migration::Result<()> {
/// let mut db = SqliteConnection::establish(":memory:")?;
/// db.batch_execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")?;
///
/// let mut source = RustMigrationSource::new();
/// let seed = RustMigration::new(|db: &mut SqliteConnection| {
///     db.batch_execute("INSERT INTO notes VALUES (7, 'first note')")
/// })
/// .with_down(|db| db.batch_execute("DELETE FROM notes WHERE id = 7"));
/// source.add_migration("0001", "seed_notes", seed)?;
///
/// db.run_pending_migrations(source.clone())?;
/// let body = diesel::select(sql::<Text>("(SELECT body FROM notes WHERE id = 7)"))
///     .get_result::<String>(&mut db)?;
/// assert_eq!(body, "first note");
///
/// let reverted = db.revert_last_migration(source)?;
/// assert_eq!(reverted.to_string(), "0001");
/// let remaining = diesel::select(sql::<BigInt>("(SELECT count(*) FROM notes)"))
///     .get_result::<i64>(&mut db)?;
/// assert_eq!(remaining, 0);
/// # Ok(())
/// # }
/// ```
pub struct RustMigrationSource<Conn>
where
    Conn: Connection,
{
    migrations: Vec<FunctionBasedMigration<Conn>>,
}

impl<Conn> Default for RustMigrationSource<Conn>
where
    Conn: Connection,
{
    fn default() -> Self {
        Self {
            migrations: Default::default(),
        }
    }
}

impl<Conn> Clone for RustMigrationSource<Conn>
where
    Conn: Connection,
{
    fn clone(&self) -> Self {
        Self {
            migrations: self.migrations.clone(),
        }
    }
}

impl<Conn> MigrationSource<Conn::Backend> for RustMigrationSource<Conn>
where
    Conn: Connection + 'static,
{
    fn migrations(&self) -> diesel::migration::Result<Vec<Box<dyn Migration<Conn::Backend>>>> {
        Ok(self
            .migrations
            .iter()
            .map(|m| Box::new(m.clone()) as Box<dyn Migration<Conn::Backend>>)
            .collect())
    }
}

impl<Conn> RustMigrationSource<Conn>
where
    Conn: Connection,
{
    /// Create a new empty migration source
    pub fn new() -> Self {
        Self {
            migrations: Vec::new(),
        }
    }

    /// Register a new migration
    ///
    /// See the documentation on the type itself for examples
    pub fn add_migration(
        &mut self,
        version: impl Into<String>,
        name: impl Into<String>,
        migration: impl TypedMigration<Conn> + 'static,
    ) -> Result<&mut Self, MigrationError> {
        self.migrations.push(FunctionBasedMigration {
            migration: Arc::new(migration),
            name: RustMigrationName {
                version: version.into(),
                name: name.into(),
            },
        });
        Ok(self)
    }
}

#[derive(Debug, Clone)]
struct RustMigrationName {
    version: String,
    name: String,
}

impl std::fmt::Display for RustMigrationName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}_{}", self.version, self.name)
    }
}

impl MigrationName for RustMigrationName {
    fn version(&self) -> MigrationVersion<'_> {
        MigrationVersion::from(&self.version)
    }
}

/// A typed rust migration for a given connection type
///
/// This type describes a typed rust migration for a specific connection type `Conn`
///
/// This trait only requires you to provide an up migration by implementing the relevant function.
/// Optionally you can overwrite the down migration and the migration settings by providing a custom
/// implementation for the relevant functions.
pub trait TypedMigration<Conn> {
    /// The implementation of the up migration.
    ///
    /// This function is supposed to migrate your database from an old schema version
    /// considered valid before this migration was written to a new schema version expected
    /// after this migration was written.
    ///
    /// This will be run inside of a transaction if `Self::run_in_transaction` is
    /// is not customized to return `false`
    fn up(&self, conn: &mut Conn) -> QueryResult<()>;

    /// The implementation of the down migration.
    ///
    /// This function is supposed to revert everything that's done in your up migration.
    ///
    /// The default returns success without changing the database schema. The harness
    /// still removes the version from its history, so the migration becomes pending
    /// again. Override this method if a revert must undo the up migration.
    ///
    /// The harness uses the same transaction setting for up and down migrations.
    fn down(&self, _conn: &mut Conn) -> QueryResult<()> {
        Ok(())
    }

    /// Should the given migration be run in a transaction or not
    ///
    /// By default diesel runs migrations inside of transactions
    /// (if the underlying database system supports that). This ensures
    /// that each migration is ever only executed as single unit or fails as
    /// single unit.
    ///
    /// Nevertheless specific database operations might require to be run
    /// outside of transactions. If you plan to use such an operation you
    /// want to provide a custom implementation of this function that returns
    /// `false`
    fn run_in_transaction(&self) -> bool {
        true
    }
}

impl<Conn, F> TypedMigration<Conn> for F
where
    F: Fn(&mut Conn) -> QueryResult<()>,
{
    fn up(&self, conn: &mut Conn) -> QueryResult<()> {
        self(conn)
    }
}

type MigrationFunction<Conn> = dyn Fn(&mut Conn) -> QueryResult<()>;

/// A rust side migration
///
/// This type represents a simple rust side migration builder
/// that allows you to register a rust callback as up and down migration
/// and that also allows you to customize the migration settings
///
/// Constructing a `RustMigration` requires to specify an up migration that
/// describes how to migrate your database schema from an old to an new version.
///
/// Down migrations, that describe how to revert the changes done by the up migrations,
/// are optional. If you don't plan to revert migrations you don't need to provide them.
pub struct RustMigration<Conn> {
    up: Box<MigrationFunction<Conn>>,
    down: Option<Box<MigrationFunction<Conn>>>,
    run_in_transaction: bool,
}

impl<Conn> RustMigration<Conn> {
    /// Construct a new instance of this type with a given up migration function.
    ///
    /// This function needs to perform any action to migrate your database from an old version
    /// to the expected new version
    pub fn new(up: impl Fn(&mut Conn) -> QueryResult<()> + 'static) -> Self {
        Self {
            up: Box::new(up),
            down: None,
            run_in_transaction: true,
        }
    }

    /// Register a down migration
    ///
    /// This function allows you to register a down migration to revert any changes done
    /// by the up migration. It is used to restore the database schema used before this migration
    /// was applied in the case of an revert. If you don't plan to revert migrations you don't need to
    /// provide a down migration.
    pub fn with_down(mut self, down: impl Fn(&mut Conn) -> QueryResult<()> + 'static) -> Self {
        self.down = Some(Box::new(down));
        self
    }

    /// Customizes the migration settings to not run this migration in a transaction
    ///
    /// By default diesel will execute migrations inside of a transaction on all database systems
    /// supporting this to ensure that migrations are either fully executed or not.
    ///
    /// Some database operations require to be run outside transactions. If you use such an
    /// operation in either your up or down migration you need to use this function to disable
    /// the default transaction behaviour.
    pub fn without_transaction(mut self) -> Self {
        self.run_in_transaction = false;
        self
    }
}

impl<Conn> TypedMigration<Conn> for RustMigration<Conn> {
    fn up(&self, conn: &mut Conn) -> QueryResult<()> {
        (self.up)(conn)
    }

    fn down(&self, conn: &mut Conn) -> QueryResult<()> {
        if let Some(down) = self.down.as_deref() {
            down(conn)?
        }
        Ok(())
    }

    fn run_in_transaction(&self) -> bool {
        self.run_in_transaction
    }
}

struct FunctionBasedMigration<Conn> {
    migration: Arc<dyn TypedMigration<Conn>>,
    name: RustMigrationName,
}

impl<Conn> Clone for FunctionBasedMigration<Conn> {
    fn clone(&self) -> Self {
        Self {
            migration: self.migration.clone(),
            name: self.name.clone(),
        }
    }
}

impl<Conn> Migration<Conn::Backend> for FunctionBasedMigration<Conn>
where
    Conn: Connection + 'static,
    Conn::Backend: 'static,
{
    fn run(
        &self,
        conn: &mut dyn diesel::connection::BoxableConnection<Conn::Backend>,
    ) -> diesel::migration::Result<()> {
        let conn = conn
            .downcast_mut::<Conn>()
            .ok_or("Unable to downcast connection type to the right type")?;
        self.migration.up(conn)?;
        Ok(())
    }

    fn revert(
        &self,
        conn: &mut dyn diesel::connection::BoxableConnection<Conn::Backend>,
    ) -> diesel::migration::Result<()> {
        let conn = conn
            .downcast_mut::<Conn>()
            .ok_or("Unable to downcast connection type to the right type")?;
        self.migration.down(conn)?;
        Ok(())
    }

    fn metadata(&self) -> &dyn MigrationMetadata {
        self as &dyn MigrationMetadata
    }

    fn name(&self) -> &dyn diesel::migration::MigrationName {
        &self.name
    }
}

impl<Conn> MigrationMetadata for FunctionBasedMigration<Conn> {
    fn run_in_transaction(&self) -> bool {
        self.migration.run_in_transaction()
    }
}
