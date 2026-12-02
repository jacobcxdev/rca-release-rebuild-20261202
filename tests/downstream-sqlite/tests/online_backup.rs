//! Back up a live WAL database and restore to a new file after shutdown.

use std::{error::Error, io, ops::ControlFlow, path::Path};

use database::{Database, diesel::connection::SimpleConnection};
use futures_executor::block_on;
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, Progress, StepResult},
};
use tempfile::{NamedTempFile, tempdir};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn read_only(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
}

/// Copy in steps so a caller can report progress or cancel between steps.
fn copy_pages(
    source: &Connection,
    destination: &mut Connection,
    mut progress: impl FnMut(Progress) -> Result<ControlFlow<()>>,
) -> Result<()> {
    let backup = Backup::new(source, destination)?;
    loop {
        match backup.step(4)? {
            StepResult::Done => return Ok(()),
            StepResult::More => {
                if progress(backup.progress())?.is_break() {
                    return Err(
                        io::Error::new(io::ErrorKind::Interrupted, "backup cancelled").into(),
                    );
                }
            }
            StepResult::Busy | StepResult::Locked => {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "database is busy").into());
            }
            other => {
                return Err(io::Error::other(format!("unexpected backup step: {other:?}")).into());
            }
        }
    }
}

/// Publish a completed backup without overwriting an existing destination.
fn backup_to(
    source: &Path,
    destination: &Path,
    progress: impl FnMut(Progress) -> Result<ControlFlow<()>>,
) -> Result<()> {
    let parent = destination
        .parent()
        .ok_or_else(|| io::Error::other("no destination directory"))?;
    let staging = NamedTempFile::new_in(parent)?.into_temp_path();
    {
        let source = read_only(source)?;
        let mut copy = Connection::open_with_flags(&staging, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        copy_pages(&source, &mut copy, progress)?;
        // Make the staged database self-contained before moving it, even for a WAL source.
        let mode: String = copy.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        if mode != "delete" {
            return Err(io::Error::other("backup still requires journal sidecars").into());
        }
        copy.close().map_err(|(_, error)| error)?;
    }
    staging.persist_noclobber(destination)?;
    Ok(())
}

fn notes(path: &Path) -> rusqlite::Result<Vec<(i64, String)>> {
    let connection = read_only(path)?;
    let mut statement = connection.prepare("SELECT id, title FROM note ORDER BY id")?;
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

fn populated(path: &Path) -> Result<Database> {
    let database = block_on(Database::builder(path).create_if_missing(true).open())?;
    block_on(database.write(|conn| {
        conn.batch_execute(
            "CREATE TABLE note(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
         INSERT INTO note VALUES (1, 'before');
         CREATE TABLE attachment(payload BLOB NOT NULL);
         INSERT INTO attachment VALUES (zeroblob(1048576));",
        )
    }))?;
    Ok(database)
}

#[test]
fn a_writer_commits_between_steps_and_a_closed_owner_restores_to_a_new_path() -> Result<()> {
    let dir = tempdir()?;
    let source = dir.path().join("active.sqlite");
    let saved = dir.path().join("backup.sqlite");
    let restored = dir.path().join("restored.sqlite");
    let database = populated(&source)?;
    assert!(std::fs::metadata(dir.path().join("active.sqlite-wal"))?.len() > 32);
    let mut changed = false;
    backup_to(&source, &saved, |progress| {
        assert!(progress.remaining > 0 && progress.remaining < progress.pagecount);
        assert!(!saved.exists());
        if !changed {
            // This uses the live owner's writer, not the backup's source connection.
            block_on(database.write(|conn| {
                conn.batch_execute(
                    "UPDATE note SET title = 'during' WHERE id = 1;
                 INSERT INTO note VALUES (2, 'same commit');",
                )
            }))?;
            changed = true;
        }
        Ok(ControlFlow::Continue(()))
    })?;
    assert!(changed);
    let expected = vec![(1, "during".to_owned()), (2, "same commit".to_owned())];
    assert_eq!(notes(&saved)?, expected);
    assert!(read_only(&saved)?.query_row(
        "SELECT payload = zeroblob(1048576) FROM attachment",
        [],
        |row| row.get::<_, bool>(0)
    )?);

    block_on(database.write(|conn| conn.batch_execute("INSERT INTO note VALUES (3, 'after')")))?;
    let mut later = expected.clone();
    later.push((3, "after".to_owned()));
    assert_eq!(notes(&source)?, later);
    assert_eq!(notes(&saved)?, expected);
    block_on(database.close())?;
    drop(database);

    backup_to(&saved, &restored, |_| Ok(ControlFlow::Continue(())))?;
    let reopened = block_on(Database::open(&restored))?;
    assert_eq!(notes(&restored)?, expected);
    assert_eq!(notes(&source)?, later);
    block_on(reopened.close())?;
    Ok(())
}

#[test]
fn cancellation_and_destination_failures_publish_no_partial_backup() -> Result<()> {
    let dir = tempdir()?;
    let source = dir.path().join("active.sqlite");
    let saved = dir.path().join("backup.sqlite");
    let database = populated(&source)?;
    let cancel = backup_to(&source, &saved, |_| Ok(ControlFlow::Break(()))).unwrap_err();
    assert_eq!(
        cancel.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::Interrupted
    );
    assert!(!saved.exists());

    // Reject a real destination-side SQLite error, not just an invalid pathname.
    Connection::open(&saved)?
        .execute_batch("CREATE TABLE original(value); INSERT INTO original VALUES (17);")?;
    let mut unwritable = read_only(&saved)?;
    let failure = copy_pages(&read_only(&source)?, &mut unwritable, |_| {
        Ok(ControlFlow::Continue(()))
    })
    .unwrap_err();
    assert_eq!(
        failure
            .downcast_ref::<rusqlite::Error>()
            .unwrap()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::ReadOnly)
    );
    drop(unwritable);
    assert!(backup_to(&source, &saved, |_| Ok(ControlFlow::Continue(()))).is_err());
    assert_eq!(
        read_only(&saved)?
            .query_row("SELECT value FROM original", [], |row| row.get::<_, i32>(0))?,
        17
    );
    assert_eq!(notes(&source)?, [(1, "before".to_owned())]);
    block_on(database.close())?;
    Ok(())
}
