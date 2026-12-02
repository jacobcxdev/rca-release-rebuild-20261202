//! Checks which SQLite snapshots can support a selective read.

use diesel::{Connection as _, RunQueryDsl, connection::SimpleConnection, dsl::sql};
use diesel::{SqliteConnection, sql_types::Integer, sqlite::SqliteLimit};

use crate::ReaderPolicySlot;

#[test]
fn only_a_pinned_main_read_supplies_a_read_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pager.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute("CREATE TABLE items(id INTEGER PRIMARY KEY)")
        .unwrap();

    assert!(super::pinned_epoch(&mut conn).is_none());
    conn.batch_execute("BEGIN DEFERRED").unwrap();
    assert!(super::pinned_epoch(&mut conn).is_none());
    crate::transaction::pin_snapshot(&mut conn).unwrap();
    assert!(super::pinned_epoch(&mut conn).is_some());
    conn.batch_execute("ROLLBACK; BEGIN IMMEDIATE").unwrap();
    assert!(super::pinned_epoch(&mut conn).is_none());
    conn.batch_execute("ROLLBACK").unwrap();
}

#[test]
fn a_failed_prepare_does_not_consume_the_next_readers_proof() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private-ledger.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute("CREATE TEMP TABLE notes(value INTEGER); INSERT INTO notes VALUES(37)")
        .unwrap();
    let mut installed = None;
    let slot = ReaderPolicySlot {
        conn: &mut conn,
        installed: &mut installed,
    };
    assert!(!format!("{slot:?}").contains("private-ledger"));
    let receipt = slot.install_transparent();
    let description = format!("{receipt:?}");

    // The policy must allow actual TEMP reads without treating them as main-file pins.
    assert_eq!(
        sql::<Integer>("SELECT value FROM temp.notes")
            .get_result::<i32>(&mut conn)
            .unwrap(),
        37
    );
    conn.batch_execute("BEGIN DEFERRED").unwrap();
    let previous = conn.set_limit(SqliteLimit::SqlLength, 1).unwrap();
    receipt.pin(&mut conn).unwrap_err();
    conn.set_limit(SqliteLimit::SqlLength, previous).unwrap();
    assert!(receipt.pin(&mut conn).unwrap());

    installed.unwrap().revoke();
    assert!(!receipt.pin(&mut conn).unwrap());
    assert_eq!(
        format!("{receipt:?}"),
        description,
        "Debug exposed the policy state"
    );
    conn.batch_execute("ROLLBACK").unwrap();
}
