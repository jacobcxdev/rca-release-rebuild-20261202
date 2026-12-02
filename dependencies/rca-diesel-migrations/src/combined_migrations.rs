// Modified for Rust Composable Architecture; see UPSTREAM.md.

use std::sync::Arc;

use diesel::backend::Backend;
use diesel::migration::{Migration, MigrationSource};

/// Combines migrations from multiple sources and sorts them by version.
///
/// Use distinct versions across all sources. The pending-migration harness
/// identifies each migration by version, not by its source or name.
///
/// # Examples
///
/// Two file-based sources can share one version sequence. Here the source
/// containing the insert is registered first, but the table must exist before
/// that insert runs. This example uses `rca-diesel` with its `sqlite` feature
/// and `tempfile` as a development dependency to create the two directories.
///
/// ```
/// use diesel::{dsl::sql, prelude::*, sql_types::Text};
/// use diesel_migrations::{CombinedMigrationSource, FileBasedMigrations, MigrationHarness};
/// use std::fs;
///
/// # fn main() -> diesel::migration::Result<()> {
/// let app = tempfile::tempdir()?;
/// let plugin = tempfile::tempdir()?;
/// let create = app.path().join("0001_create_notes");
/// let seed = plugin.path().join("0002_seed_notes");
/// fs::create_dir(&create)?;
/// fs::create_dir(&seed)?;
/// fs::write(create.join("up.sql"), "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")?;
/// fs::write(seed.join("up.sql"), "INSERT INTO notes VALUES (7, 'from plugin')")?;
///
/// let mut combined = CombinedMigrationSource::default();
/// combined.add_source(FileBasedMigrations::from_path(plugin.path())?);
/// combined.add_source(FileBasedMigrations::from_path(app.path())?);
/// let mut db = SqliteConnection::establish(":memory:")?;
/// let applied = db.run_pending_migrations(combined)?;
/// assert_eq!(applied.iter().map(ToString::to_string).collect::<Vec<_>>(), ["0001", "0002"]);
/// let body = diesel::select(sql::<Text>("(SELECT body FROM notes WHERE id = 7)"))
///     .get_result::<String>(&mut db)?;
/// assert_eq!(body, "from plugin");
/// # Ok(())
/// # }
/// ```
#[derive(Default, Clone)]
pub struct CombinedMigrationSource<DB> {
    sources: Vec<Arc<dyn MigrationSource<DB> + Send + Sync>>,
}

impl<DB> CombinedMigrationSource<DB>
where
    DB: Backend,
{
    /// Register another source with the given migration source
    pub fn add_source(&mut self, source: impl MigrationSource<DB> + Send + Sync + 'static) {
        self.sources.push(Arc::new(source))
    }
}

impl<DB> MigrationSource<DB> for CombinedMigrationSource<DB>
where
    DB: Backend,
{
    fn migrations(&self) -> diesel::migration::Result<Vec<Box<dyn Migration<DB>>>> {
        let mut migrations = Vec::new();
        for source in &self.sources {
            migrations.extend(source.migrations()?);
        }
        migrations.sort_by(|m1, m2| m1.name().version().cmp(&m2.name().version()));
        Ok(migrations)
    }
}
