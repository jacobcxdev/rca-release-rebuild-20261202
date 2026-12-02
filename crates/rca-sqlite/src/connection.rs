//! Opens a private writer and a separate read-only connection to the same local file.

use std::{fmt::Write as _, io, path::Path, time::Duration};

use diesel::{
    Connection, RunQueryDsl,
    connection::SimpleConnection,
    dsl::sql,
    sql_types::{BigInt, Integer, Text},
    sqlite::{SqliteConnection, SqliteLimit},
};

use crate::{
    error::{BoxError, Error, ErrorKind, Operation, WriteError},
    transaction,
};

#[cfg(test)]
mod policy_tests;
#[cfg(test)]
mod tests;

/// Installs the application's functions and collations on each new connection.
pub(super) type Configure = dyn Fn(&mut SqliteConnection) -> Result<(), BoxError> + Send;

/// Installs the application's policy on its dedicated writer.
type WriterInstaller = dyn FnOnce(crate::WriterPolicySlot<'_>) + Send;

/// Installs the application's policy on its dedicated reader.
type ReaderInstaller = dyn FnOnce(crate::ReaderPolicySlot<'_>) + Send;

/// Owns trusted setup until both connections finish opening on the worker.
#[derive(Default)]
pub(crate) struct Setup {
    /// Requests built-in tracking only on otherwise unclaimed connections.
    pub(crate) track_keyed_updates: bool,
    /// Optional host callback that takes precedence over built-in writer tracking.
    pub(crate) writer_policy: Option<Box<WriterInstaller>>,
    /// The host's existing authoritative read-policy installation site, if any.
    pub(crate) reader_policy: Option<Box<ReaderInstaller>>,
    /// Registers functions and collations before schema-dependent SQL runs.
    pub(crate) configure: Option<Box<Configure>>,
    /// Installs connection-local objects against the migrated main schema.
    pub(crate) temp: TempSchema,
}

/// SQL batches for the private schemas of the two connections.
#[derive(Default)]
pub(crate) struct TempSchema {
    /// Creates views visible to live queries on the reader.
    pub(crate) reader: String,
    /// Creates views and triggers local to writes on this owner.
    pub(crate) writer: String,
}

/// Owns one application upgrade inside the writer's immediate transaction.
pub(crate) type Migration = Box<dyn FnOnce(&mut SqliteConnection) -> Result<(), BoxError> + Send>;

/// Opens the writer first so the reader never sees a partially migrated schema.
pub(crate) fn open(
    path: &Path,
    create: bool,
    setup: Option<&Configure>,
    migration: Option<Migration>,
    require_fts5: bool,
    temp: &TempSchema,
    before_configure: impl FnOnce(&mut SqliteConnection),
) -> Result<(SqliteConnection, SqliteConnection), Error> {
    let uri = file_uri(path)?;
    let mut writer = establish(&uri, if create { "rwc" } else { "rw" })?;
    before_configure(&mut writer);
    configure(&mut writer, true, setup, require_fts5)?;
    let migrated = migration.is_some();
    if let Some(upgrade) = migration {
        transaction::immediate(&mut writer, Operation::Migrate, upgrade).map_err(|error| {
            match error {
                WriteError::Rejected(cause) => Error::migration_rejection(cause, None),
                WriteError::Indeterminate {
                    reason: Some(cause),
                    error: rollback,
                } => Error::migration_rejection(cause, Some(rollback)),
                WriteError::Database(error)
                | WriteError::Indeterminate {
                    reason: None,
                    error,
                } => error,
            }
        })?;
    }
    if !temp.writer.is_empty() {
        install_temp(&mut writer, &temp.writer)?;
    }
    if migrated || !temp.writer.is_empty() {
        verify(&mut writer, true, require_fts5)?;
    }

    let mut reader = establish(&uri, "ro")?;
    configure(&mut reader, false, setup, require_fts5)?;
    if !temp.reader.is_empty() {
        let configuration = |cause| Error::diesel(Operation::Configure, cause);
        reader
            .batch_execute("PRAGMA query_only = OFF")
            .map_err(configuration)?;
        install_temp(&mut reader, &temp.reader)?;
        reader
            .batch_execute("PRAGMA query_only = ON")
            .map_err(configuration)?;
        verify(&mut reader, false, require_fts5)?;
    }
    Ok((writer, reader))
}

/// Runs one trusted TEMP batch in a transaction before the handle is published.
fn install_temp(conn: &mut SqliteConnection, sql: &str) -> Result<(), Error> {
    conn.transaction(|conn| conn.batch_execute(sql))
        .map_err(|cause| Error::diesel(Operation::Configure, cause))
}

/// Adds private-cache and access options only after encoding the path bytes.
#[expect(
    unsafe_code,
    reason = "Diesel does not expose the actual SQLite file access mode"
)]
fn establish(uri: &str, mode: &str) -> Result<SqliteConnection, Error> {
    let mut conn = SqliteConnection::establish(&format!("{uri}?mode={mode}&cache=private"))
        .map_err(|cause| Error::caused(Operation::Open, ErrorKind::Open, Box::new(cause)))?;
    // SAFETY: Only inspect the open main file using a static, terminated name.
    // Nothing stores or closes the handle, runs SQL, or touches a statement.
    let actual = unsafe {
        conn.with_raw_connection(|db| libsqlite3_sys::sqlite3_db_readonly(db, c"main".as_ptr()))
    };
    if actual != i32::from(mode == "ro") {
        return Err(Error::caused(
            Operation::Open,
            ErrorKind::Open,
            Box::new(io::Error::other(
                "SQLite did not grant the requested file access",
            )),
        ));
    }
    Ok(conn)
}

/// Converts a filesystem path to a file URI without accepting URI options from it.
fn file_uri(path: &Path) -> Result<String, Error> {
    fn invalid_path() -> Error {
        Error::caused(
            Operation::Open,
            ErrorKind::Open,
            Box::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a local SQLite file path",
            )),
        )
    }
    if path.as_os_str().is_empty()
        || path == Path::new(":memory:")
        || path.as_os_str().as_encoded_bytes().contains(&0)
    {
        return Err(invalid_path());
    }
    let absolute = std::path::absolute(path)
        .map_err(|cause| Error::caused(Operation::Open, ErrorKind::Open, Box::new(cause)))?;
    let mut uri = String::from("file://localhost");
    #[cfg(windows)]
    let windows_path = {
        use std::path::{Component, Prefix};
        if !matches!(absolute.components().next(), Some(Component::Prefix(prefix))
            if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)))
        {
            return Err(invalid_path());
        }
        let text = absolute.to_str().ok_or_else(invalid_path)?;
        uri.push('/');
        text.strip_prefix(r"\\?\")
            .unwrap_or(text)
            .replace('\\', "/")
    };
    #[cfg(windows)]
    let bytes = windows_path.as_bytes();
    #[cfg(not(windows))]
    let bytes = absolute.as_os_str().as_encoded_bytes();
    for &byte in bytes {
        match byte {
            b'/' | b':' | b'-' | b'.' | b'_' | b'~' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' => {
                uri.push(char::from(byte));
            }
            // SQLite treats '?' and '#' as URI delimiters and decodes '%'.
            // Encode bytes, not characters: Unix filenames need not be UTF-8.
            _ => write!(uri, "%{byte:02X}").expect("writing to String cannot fail"),
        }
    }
    Ok(uri)
}

/// Applies mandatory settings, runs trusted application setup, then verifies the result.
fn configure(
    conn: &mut SqliteConnection,
    writer: bool,
    setup: Option<&Configure>,
    require_fts5: bool,
) -> Result<(), Error> {
    let configuration = |cause| Error::diesel(Operation::Configure, cause);
    // Give short, concurrent migrations time to release their writer lock.
    // SQLite waits for the lock; it never re-executes the application callback.
    conn.set_busy_timeout(Duration::from_secs(5));
    // SQLite only caps ATTACHED at its compile-time maximum. Zero always fits.
    conn.set_limit(SqliteLimit::Attached, 0)
        .expect("SQLite accepts zero attached databases");
    // The bundled SQLite always recognises SQLITE_DBCONFIG_ENABLE_FKEY.
    // Using db_config also keeps SQL authorizers out of this connection setting.
    conn.set_foreign_keys_enabled(true)
        .expect("the bundled SQLite supports foreign-key configuration");
    let settings = if writer {
        "PRAGMA main.journal_mode = WAL; PRAGMA main.synchronous = FULL"
    } else {
        "PRAGMA query_only = ON"
    };
    conn.batch_execute(settings).map_err(configuration)?;
    if let Some(setup) = setup {
        setup(conn).map_err(|cause| {
            Error::caused(Operation::Configure, ErrorKind::Configuration, cause)
        })?;
    }
    verify(conn, writer, require_fts5)
}

/// Checks the actual connection policy before migrations or public queries can use it.
fn verify(conn: &mut SqliteConnection, writer: bool, require_fts5: bool) -> Result<(), Error> {
    let configuration = |cause| Error::diesel(Operation::Configure, cause);
    // SQLite can return a different journal mode even when the PRAGMA succeeds.
    let journal = sql::<Text>("PRAGMA main.journal_mode")
        .get_result::<String>(conn)
        .map_err(configuration)?;
    let synchronous = sql::<Integer>("PRAGMA main.synchronous")
        .get_result::<i32>(conn)
        .map_err(configuration)?;
    let query_only = sql::<Integer>("PRAGMA query_only")
        .get_result::<i32>(conn)
        .map_err(configuration)?;
    let foreign_keys = conn
        .are_foreign_keys_enabled()
        .expect("the bundled SQLite supports foreign-key configuration");
    if !journal.eq_ignore_ascii_case("wal")
        || !foreign_keys
        || conn.get_limit(SqliteLimit::Attached) != 0
        || query_only != i32::from(!writer)
        // SQLite spells FULL as 2 in a PRAGMA result.
        || (writer && synchronous != 2)
    {
        return Err(Error::caused(
            Operation::Configure,
            ErrorKind::Configuration,
            Box::new(io::Error::other("managed SQLite settings were not applied")),
        ));
    }
    if require_fts5 {
        // Probe the linked FTS5 module without creating any schema objects.
        conn.batch_execute("SELECT fts5_source_id()")
            .map_err(configuration)?;
    }
    Ok(())
}

/// Samples external changes to the main file. Compare values only on the same connection.
pub(crate) fn data_version(conn: &mut SqliteConnection) -> Result<i64, Error> {
    sql::<BigInt>("PRAGMA main.data_version")
        .get_result::<i64>(conn)
        .map_err(|cause| Error::diesel(Operation::Monitor, cause))
}

/// Reads the original reader pager's local counter, without running a statement.
/// The caller must have just sampled the monitor or pinned the requested snapshot.
pub(crate) fn reader_epoch(conn: &mut SqliteConnection) -> Option<u32> {
    pager_epoch(conn, false)
}

/// Reads the pager counter only while the main file has an active read transaction.
pub(crate) fn pinned_epoch(conn: &mut SqliteConnection) -> Option<u32> {
    pager_epoch(conn, true)
}

/// Reads the main pager's change counter, optionally requiring an active read transaction.
#[expect(
    unsafe_code,
    reason = "Diesel has no typed interface for SQLite pager state"
)]
fn pager_epoch(conn: &mut SqliteConnection, pinned: bool) -> Option<u32> {
    let mut value = 0u32;
    // SAFETY: This file control writes exactly one unsigned 32-bit integer.
    // Neither the main database pointer nor the output address escapes the call.
    let result = unsafe {
        conn.with_raw_connection(|db| {
            if pinned
                && libsqlite3_sys::sqlite3_txn_state(db, c"main".as_ptr())
                    != libsqlite3_sys::SQLITE_TXN_READ
            {
                return libsqlite3_sys::SQLITE_NOTFOUND;
            }
            libsqlite3_sys::sqlite3_file_control(
                db,
                c"main".as_ptr(),
                libsqlite3_sys::SQLITE_FCNTL_DATA_VERSION,
                (&raw mut value).cast(),
            )
        })
    };
    (result == libsqlite3_sys::SQLITE_OK).then_some(value)
}
