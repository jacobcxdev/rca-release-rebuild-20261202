//! Challenges row receipts against real statement, trigger, and transaction callbacks.

use super::{Changes, WriterPolicySlot, file, install, rows};
use crate::writer_policy::WriterPolicy;
use diesel::{RunQueryDsl, SqliteConnection, connection::SimpleConnection, sql_query};

/// Drives the real hooks through statement completion, leaving the native transaction open.
fn observe(conn: &mut SqliteConnection, policy: &mut WriterPolicy, statement: &str) -> usize {
    policy.begin();
    conn.batch_execute("BEGIN IMMEDIATE").unwrap();
    policy.start_scalar();
    let n = sql_query(statement).execute(conn).unwrap();
    policy.check_scalar(conn, n);
    n
}

#[test]
fn debug_keeps_the_writer_and_its_policy_opaque() {
    let (_dir, _outside, mut conn) = file("");
    let mut installed = Some(install(&mut conn));
    let slot = WriterPolicySlot {
        conn: &mut conn,
        installed: &mut installed,
    };
    assert_eq!(format!("{slot:?}"), "WriterPolicySlot { .. }");
}

#[test]
fn a_rollback_cannot_stand_in_for_the_expected_begin() {
    let (_dir, outside, mut conn) = file("");
    let mut policy = install(&mut conn);
    conn.batch_execute("BEGIN IMMEDIATE").unwrap();
    policy.begin();
    conn.batch_execute("ROLLBACK; BEGIN IMMEDIATE").unwrap();
    policy.start_scalar();
    let n = sql_query("UPDATE items SET value=55 WHERE id=3")
        .execute(&mut conn)
        .unwrap();
    policy.check_scalar(&mut conn, n);
    conn.batch_execute("COMMIT").unwrap();
    assert_eq!(policy.finish_scalar(true), Changes::All);
    assert_eq!(rows(&outside), [(3, 55), (9, 30)]);
}

#[test]
fn one_affected_row_does_not_prove_a_keyed_update() {
    for (setup, statement, expected) in [
        (
            "DELETE FROM items WHERE id=9",
            "UPDATE items SET value=55",
            vec![(3, 55)],
        ),
        (
            "",
            "UPDATE items SET value=55 WHERE value=20",
            vec![(3, 55), (9, 30)],
        ),
        (
            "",
            "UPDATE items SET id=5 WHERE id=3",
            vec![(5, 20), (9, 30)],
        ),
        (
            "CREATE TEMP TABLE selected(id INTEGER); INSERT INTO selected VALUES(3)",
            "UPDATE items SET value=55 WHERE id IN (SELECT id FROM temp.selected)",
            vec![(3, 55), (9, 30)],
        ),
        (
            "CREATE TABLE selected(id INTEGER); INSERT INTO selected VALUES(3)",
            "UPDATE items SET value=55 WHERE id IN (SELECT id FROM selected)",
            vec![(3, 55), (9, 30)],
        ),
        (
            "CREATE TABLE amounts(total INTEGER); INSERT INTO amounts VALUES(55)",
            "UPDATE items SET value=(SELECT total FROM amounts) WHERE id=3",
            vec![(3, 55), (9, 30)],
        ),
    ] {
        let (_dir, outside, mut conn) = file("");
        conn.batch_execute(setup).unwrap();
        let mut policy = install(&mut conn);
        assert_eq!(observe(&mut conn, &mut policy, statement), 1, "{statement}");
        conn.batch_execute("COMMIT").unwrap();
        assert_eq!(policy.finish_scalar(true), Changes::All, "{statement}");
        assert_eq!(rows(&outside), expected);
    }
}

#[test]
fn a_second_table_changed_by_a_trigger_needs_a_broad_refresh() {
    let (_dir, outside, mut conn) = file("");
    // The BEFORE trigger updates a different table before the target row's hook.
    // The AFTER trigger inserts row 7 and deletes row 6.
    conn.batch_execute(
        "CREATE TABLE audit(id INTEGER PRIMARY KEY, value INTEGER);
         INSERT INTO audit VALUES(6,0);
         CREATE TRIGGER record_before BEFORE UPDATE ON items BEGIN
           UPDATE audit SET value=NEW.value WHERE id=6;
         END;
         CREATE TRIGGER record_after AFTER UPDATE ON items BEGIN
           INSERT INTO audit VALUES(7,OLD.value);
           DELETE FROM audit WHERE id=6;
         END;",
    )
    .unwrap();
    let mut writer = super::owned(conn);
    assert_eq!(
        super::update(&mut writer, 3, 55).unwrap(),
        (1, Changes::All)
    );
    assert_eq!(rows(&outside), [(3, 55), (9, 30)]);
    let audit: (i64, i64, i64) = outside
        .query_row("SELECT count(*), min(id), min(value) FROM audit", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(audit, (1, 7, 20));
}

#[test]
fn an_update_to_an_attached_table_cannot_name_a_row_in_main() {
    let (_dir, outside, mut conn) = file("");
    conn.batch_execute(
        "ATTACH ':memory:' AS other;
         CREATE TABLE other.items(id INTEGER PRIMARY KEY, value INTEGER);
         INSERT INTO other.items VALUES(3,20);",
    )
    .unwrap();
    let mut policy = install(&mut conn);
    let sql = "UPDATE other.items SET value=55 WHERE id=3";
    assert_eq!(observe(&mut conn, &mut policy, sql), 1);
    conn.batch_execute("COMMIT").unwrap();
    assert_eq!(policy.finish_scalar(true), Changes::All);
    assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
}

#[test]
fn rollback_after_a_matching_update_discards_its_provisional_row() {
    let (_dir, outside, mut conn) = file("");
    let mut policy = install(&mut conn);
    let sql = "UPDATE items SET value=55 WHERE id=3";
    assert_eq!(observe(&mut conn, &mut policy, sql), 1);
    conn.batch_execute("ROLLBACK").unwrap();
    assert_eq!(policy.finish_scalar(false), Changes::All);
    assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
}

#[test]
fn an_authorised_commit_can_still_fail_and_a_retry_cannot_reuse_its_evidence() {
    for retry in [false, true] {
        let (_dir, outside, mut conn) = super::file_with_journal("", "DELETE");
        conn.set_busy_timeout(std::time::Duration::ZERO);
        let mut policy = install(&mut conn);
        outside.execute_batch("BEGIN").unwrap();
        assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
        let sql = "UPDATE items SET value=55 WHERE id=3";
        assert_eq!(observe(&mut conn, &mut policy, sql), 1);
        assert!(matches!(
            conn.batch_execute("COMMIT"),
            Err(diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::Unknown,
                _
            ))
        ));
        assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
        outside.execute_batch("ROLLBACK").unwrap();
        if retry {
            conn.batch_execute("COMMIT").unwrap();
            assert_eq!(policy.finish_scalar(true), Changes::All);
            assert_eq!(rows(&outside), [(3, 55), (9, 30)]);
        } else {
            assert_eq!(policy.finish_scalar(false), Changes::All);
            conn.batch_execute("ROLLBACK").unwrap();
            assert_eq!(rows(&outside), [(3, 20), (9, 30)]);
        }
    }
}

#[test]
fn a_batch_with_two_physical_rows_never_yields_the_first_row_as_its_receipt() {
    let (_dir, outside, mut conn) = file("");
    let mut policy = install(&mut conn);
    let sql = "UPDATE items SET value=55 WHERE id IN (3,9)";
    assert_eq!(observe(&mut conn, &mut policy, sql), 2);
    conn.batch_execute("COMMIT").unwrap();
    assert_eq!(policy.finish_scalar(true), Changes::All);
    assert_eq!(rows(&outside), [(3, 55), (9, 55)]);
}

#[test]
fn a_cached_delete_after_the_candidate_update_invalidates_the_single_row_receipt() {
    use diesel::QueryDsl;

    let (_dir, outside, mut conn) = file("");
    let mut policy = install(&mut conn);
    // Prepare the DELETE once. Reuse it after the candidate so the update hook,
    // not a fresh preparation, must reject the second physical change.
    let delete = |id: i64| diesel::delete(super::items::table.find(id));
    assert_eq!(delete(99).execute(&mut conn).unwrap(), 0);
    let sql = "UPDATE items SET value=55 WHERE id=3";
    assert_eq!(observe(&mut conn, &mut policy, sql), 1);
    assert_eq!(delete(9).execute(&mut conn).unwrap(), 1);
    conn.batch_execute("COMMIT").unwrap();
    assert_eq!(policy.finish_scalar(true), Changes::All);
    assert_eq!(rows(&outside), [(3, 55)]);
}
