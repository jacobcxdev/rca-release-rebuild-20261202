//! Checks the application's version history before handing pending steps to Diesel.

use std::collections::BTreeMap;

use diesel::{SqliteConnection, migration::MigrationSource, sqlite::Sqlite};
use diesel_migrations::MigrationHarness;

use crate::error::BoxError;

/// Applies an append-only history while the caller holds the immediate writer transaction.
pub(crate) fn apply(
    conn: &mut SqliteConnection,
    source: &impl MigrationSource<Sqlite>,
) -> Result<(), BoxError> {
    let mut registered = BTreeMap::new();
    for step in source.migrations()? {
        let version = step.name().version().as_owned();
        if registered.insert(version, step).is_some() {
            return Err("duplicate Diesel migration version".into());
        }
    }

    // Diesel returns installed versions newest first. An unknown version or a
    // hole in the known prefix means this application cannot safely proceed.
    let installed = conn.applied_migrations()?;
    if !registered
        .keys()
        .take(installed.len())
        .eq(installed.iter().rev())
    {
        return Err("installed migrations are not a prefix of the registered versions".into());
    }
    let pending = registered.values().skip(installed.len());
    if pending
        .clone()
        .any(|step| !step.metadata().run_in_transaction())
    {
        return Err("a pending migration requires an offline upgrade".into());
    }
    for step in pending {
        conn.run_migration(step.as_ref())?;
    }
    Ok(())
}
