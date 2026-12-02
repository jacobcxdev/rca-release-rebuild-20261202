//! Exercises the writer's tentative row, transaction boundary, and custody loss.

use std::sync::{Arc, Mutex};

use crate::{WriteError, WriterPolicySlot, changes::Changes, transaction::Writer};
use diesel::{
    prelude::*,
    result::{DatabaseErrorKind, Error as DieselError},
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use rusqlite::Connection as Oracle;

mod transitions;

diesel::table! { items(id) { id -> BigInt, value -> BigInt, } }

/// Seed from the other connection before the owned writer first opens the file.
fn file(constraint: &str) -> (tempfile::TempDir, Oracle, SqliteConnection) {
    file_with_journal(constraint, "WAL")
}

/// Sets the journal mode before opening the writer. In DELETE mode a reader can block commit.
fn file_with_journal(
    constraint: &str,
    journal: &str,
) -> (tempfile::TempDir, Oracle, SqliteConnection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scalar.sqlite");
    let outside = Oracle::open(&path).unwrap();
    outside
        .execute_batch(&format!(
            "PRAGMA journal_mode={journal};
         CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER NOT NULL {constraint});
         INSERT INTO items VALUES(3,20),(9,30);"
        ))
        .unwrap();
    let conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    (dir, outside, conn)
}

fn rows(c: &Oracle) -> Vec<(i64, i64)> {
    c.prepare("SELECT id,value FROM items ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn install(conn: &mut SqliteConnection) -> super::WriterPolicy {
    let mut installed = None;
    WriterPolicySlot {
        conn,
        installed: &mut installed,
    }
    .track_statements();
    let mut policy = installed.unwrap();
    policy.start(conn);
    policy
}

fn owned(mut conn: SqliteConnection) -> Writer {
    let policy = install(&mut conn);
    let mut writer = Writer::new(conn);
    writer.policy = Some(policy);
    writer
}

fn update(
    writer: &mut Writer,
    id: i64,
    value: i64,
) -> Result<(usize, Changes), WriteError<DieselError>> {
    writer.execute_statement(diesel::update(items::table.find(id)).set(items::value.eq(value)))
}

#[test]
fn a_matched_update_carries_the_original_writer_version_but_no_match_does_not() {
    let (_dir, outside, conn) = file("");
    let mut writer = owned(conn);
    let origin = writer.version().unwrap();
    assert_eq!(
        update(&mut writer, 3, 41).unwrap(),
        (
            1,
            Changes::PendingUpdate {
                table: "items".into(),
                id: 3,
                origin
            }
        )
    );
    assert_eq!(rows(&outside), [(3, 41), (9, 30)]);
    assert_eq!(update(&mut writer, 17, 42).unwrap(), (0, Changes::All));
    assert_eq!(rows(&outside), [(3, 41), (9, 30)]);
}

#[test]
fn a_unique_conflict_can_remove_an_unreported_row_or_roll_back_the_statement() {
    for replace in [false, true] {
        let rule = if replace {
            "UNIQUE ON CONFLICT REPLACE"
        } else {
            "UNIQUE ON CONFLICT ABORT"
        };
        let (_dir, outside, conn) = file(rule);
        let mut writer = owned(conn);
        let result = update(&mut writer, 3, 30);
        if replace {
            assert_eq!(result.unwrap(), (1, Changes::All));
            assert_eq!(rows(&outside), [(3, 30)]);
        } else {
            assert!(matches!(
                result,
                Err(WriteError::Rejected(DieselError::DatabaseError(
                    DatabaseErrorKind::UniqueViolation,
                    _
                )))
            ));
            assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
            // The rejection left the writer able to start another real transaction.
            assert_eq!(update(&mut writer, 3, 31).unwrap(), (1, Changes::All));
            assert_eq!(rows(&outside), [(3, 31), (9, 30)]);
        }
    }
}

#[test]
fn observing_an_external_change_does_not_rebase_a_cached_shape() {
    let (_dir, outside, conn) = file("");
    let mut writer = owned(conn);
    let first = writer.version().unwrap();
    assert!(
        matches!(update(&mut writer, 3, 21).unwrap(), (1, Changes::PendingUpdate { origin, .. }) if origin == first)
    );
    outside
        .execute("UPDATE items SET value=77 WHERE id=9", [])
        .unwrap();
    let (count, receipt) = update(&mut writer, 3, 22).unwrap();
    assert_eq!(count, 1);
    // Before the later probe, a candidate may still carry only the old shape origin.
    assert!(
        matches!(receipt, Changes::All)
            || matches!(receipt, Changes::PendingUpdate { origin, .. } if origin == first)
    );
    let current = writer.version().unwrap();
    assert_ne!(current, first);
    assert_eq!(update(&mut writer, 3, 23).unwrap(), (1, Changes::All));
    assert_eq!(rows(&outside), [(3, 23), (9, 77)]);
}

#[test]
fn a_displaced_begin_authoriser_sees_the_real_update_but_no_shape_queries() {
    let (_dir, outside, mut conn) = file("");
    let policy = install(&mut conn);
    let actions = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&actions);
    conn.on_authorize(move |action| {
        let observed = match action {
            AuthorizerContext::Transaction(t) if t.operation == Some("BEGIN") => Some("begin"),
            AuthorizerContext::Update(u) if u.table == Some("items") => Some("update"),
            AuthorizerContext::Pragma(_) => Some("probe"),
            AuthorizerContext::Read(r)
                if matches!(r.table, Some("sqlite_schema" | "sqlite_master")) =>
            {
                Some("probe")
            }
            _ => None,
        };
        if let Some(action) = observed {
            seen.lock().unwrap().push(action);
        }
        AuthorizerDecision::Allow
    });
    let mut writer = Writer::new(conn);
    writer.policy = Some(policy);
    assert_eq!(update(&mut writer, 3, 41).unwrap(), (1, Changes::All));
    assert_eq!(&*actions.lock().unwrap(), &["begin", "update"]);
    assert_eq!(rows(&outside), [(3, 41), (9, 30)]);
}

#[test]
fn a_raw_writer_handoff_retires_the_previously_qualified_shape() {
    let (_dir, outside, conn) = file("");
    let mut writer = owned(conn);
    assert!(matches!(
        update(&mut writer, 3, 21).unwrap(),
        (1, Changes::PendingUpdate { id: 3, .. })
    ));
    let count = writer
        .write(|c| {
            diesel::update(items::table.find(9_i64))
                .set(items::value.eq(81_i64))
                .execute(c)
        })
        .unwrap();
    assert_eq!(count, 1);
    // A probe admitted before the raw handoff cannot certify the old policy.
    assert_eq!(writer.version(), None);
    assert_eq!(update(&mut writer, 3, 22).unwrap(), (1, Changes::All));
    assert_eq!(rows(&outside), [(3, 22), (9, 81)]);
}

#[test]
fn a_locked_startup_writer_revokes_the_reader_and_keeps_later_updates_broad() {
    let (dir, outside, mut conn) = file("");
    let mut reader =
        SqliteConnection::establish(dir.path().join("scalar.sqlite").to_str().unwrap()).unwrap();
    let mut installed = None;
    let receipt = crate::ReaderPolicySlot {
        conn: &mut reader,
        installed: &mut installed,
    }
    .install_transparent();
    assert!(receipt.pin(&mut reader).unwrap());

    let mut staged = None;
    WriterPolicySlot {
        conn: &mut conn,
        installed: &mut staged,
    }
    .track_statements();
    let mut policy = staged.unwrap();
    policy.reader = installed;
    conn.set_busy_timeout(std::time::Duration::ZERO);
    outside.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(policy.start(&mut conn), None);
    outside.execute_batch("ROLLBACK").unwrap();
    assert!(!receipt.pin(&mut reader).unwrap());

    let mut writer = Writer::new(conn);
    writer.policy = Some(policy);
    assert_eq!(update(&mut writer, 3, 51).unwrap(), (1, Changes::All));
    assert_eq!(rows(&outside), [(3, 51), (9, 30)]);
}
