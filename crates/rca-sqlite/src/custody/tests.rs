//! Checks which single SELECTs can describe their reads on a pinned SQLite snapshot.

use super::{ReadRegion, ReaderPolicyReceipt, ReaderPolicySlot};
use crate::{ReadResult, connection, transaction};
use diesel::{
    Connection as _, QueryableByName, RunQueryDsl, SqliteConnection,
    connection::InstrumentationEvent,
    prelude::QueryDsl,
    sql_types::Integer,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};

diesel::table! { entries (id) { id -> Integer, value -> Integer, } }

fn reader(extra: &str, temp: &str) -> (tempfile::TempDir, SqliteConnection, ReaderPolicyReceipt) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("regions.sqlite");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
         CREATE TABLE flags(entry INTEGER NOT NULL, visible INTEGER NOT NULL);
         CREATE TABLE extras(value INTEGER NOT NULL);
         INSERT INTO entries VALUES(1,16),(2,24);
         INSERT INTO flags VALUES(1,1),(2,0);
         INSERT INTO extras VALUES(32);",
    )
    .unwrap();
    db.execute_batch(extra).unwrap();
    drop(db);
    let (_, mut conn) = connection::open(
        &path,
        false,
        None,
        None,
        false,
        &connection::TempSchema {
            reader: temp.to_owned(),
            ..Default::default()
        },
        |_| {},
    )
    .unwrap();
    let mut installed = None;
    let policy = ReaderPolicySlot {
        conn: &mut conn,
        installed: &mut installed,
    }
    .install_transparent();
    (dir, conn, policy)
}

#[derive(QueryableByName)]
struct Number {
    #[diesel(sql_type = Integer)]
    value: i32,
}

// sql_query does not cache these statements; each invocation runs exactly one SELECT.
fn values(conn: &mut SqliteConnection, sql: &str) -> ReadResult<Vec<i32>> {
    Ok(diesel::sql_query(sql)
        .load::<Number>(conn)?
        .into_iter()
        .map(|row| row.value)
        .collect())
}

fn capture(
    conn: &mut SqliteConnection,
    policy: &ReaderPolicyReceipt,
    sql: &str,
) -> (Vec<i32>, Option<ReadRegion>) {
    transaction::read(conn, |conn| {
        assert!(policy.pin(conn)?);
        policy.record_read(conn, |conn| values(conn, sql))
    })
    .unwrap()
    .unwrap()
}

#[test]
fn a_hidden_join_predicate_and_both_union_arms_contribute_tables() {
    let (_dir, mut conn, policy) = reader("", "");
    let (rows, joined) = capture(
        &mut conn,
        &policy,
        "SELECT e.value FROM main.entries AS e JOIN main.flags AS f ON f.entry=e.id
         WHERE f.visible=1",
    );
    assert_eq!(rows, [16]);
    let mut joined = joined.unwrap();
    assert!(joined.contains_table("entries"));
    assert!(joined.contains_table("flags"));
    assert!(!joined.contains_table("extras"));

    let (rows, compound) = capture(
        &mut conn,
        &policy,
        "SELECT value FROM main.entries UNION SELECT value FROM main.extras ORDER BY value",
    );
    assert_eq!(rows, [16, 24, 32]);
    let compound = compound.unwrap();
    assert!(compound.contains_table("entries"));
    assert!(compound.contains_table("extras"));
    assert!(!compound.contains_table("flags"));
    joined.union(compound);
    assert!(joined.contains_table("flags"));
    assert!(joined.contains_table("extras"));
    assert!(!joined.contains_table("unrelated"));
}

#[test]
fn an_empty_result_can_depend_on_a_table_but_a_constant_does_not_prove_a_region() {
    let (_dir, mut conn, policy) = reader("", "");
    let (rows, region) = capture(
        &mut conn,
        &policy,
        "SELECT value FROM main.entries WHERE value=99",
    );
    assert_eq!(rows, Vec::<i32>::new());
    assert!(region.unwrap().contains_table("entries"));
    let (rows, region) = capture(&mut conn, &policy, "SELECT 99 AS value");
    assert_eq!(rows, [99]);
    assert!(region.is_none());
}

#[test]
fn a_real_prepare_replaces_remembered_inputs_or_widens_to_all() {
    let (_dir, mut conn, policy) = reader("", "");
    transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        let epoch = connection::pinned_epoch(conn).unwrap();
        let (_, previous) =
            policy.record_read(conn, |conn| values(conn, "SELECT value FROM extras"))?;
        let (rows, current) =
            policy.record_or_reuse(conn, Some((epoch, previous.unwrap())), |conn| {
                values(conn, "SELECT value FROM entries ORDER BY id")
            })?;
        assert_eq!(rows, [16, 24]);
        let current = current.unwrap();
        assert!(current.contains_table("entries"));
        assert!(!current.contains_table("extras"));
        let (rows, unknown) = policy.record_or_reuse(conn, Some((epoch, current)), |conn| {
            values(conn, "SELECT 99 AS value")
        })?;
        assert_eq!(rows, [99]);
        assert!(unknown.is_none());
        Ok(())
    })
    .unwrap()
    .unwrap();
}

#[test]
fn views_functions_temp_and_fts_shadow_reads_keep_their_values_without_a_region() {
    for (sql, expected) in [
        ("SELECT value FROM main.exposed", 16),
        (
            "SELECT abs(value) AS value FROM main.entries WHERE id=1",
            16,
        ),
        ("SELECT value FROM entries", 41),
        ("SELECT value FROM main.entries WHERE id=1", 16),
        (
            "SELECT rowid AS value FROM main.search WHERE search MATCH 'needle'",
            7,
        ),
        ("SELECT id AS value FROM main.search_content", 7),
    ] {
        let (_dir, mut conn, policy) = reader(
            "CREATE VIEW exposed AS SELECT value FROM entries WHERE id=1;
             CREATE VIRTUAL TABLE search USING fts5(body);
             INSERT INTO search(rowid,body) VALUES(7,'needle');",
            "CREATE TEMP TABLE entries(value INTEGER); INSERT INTO entries VALUES(41);",
        );
        let (rows, region) = capture(&mut conn, &policy, sql);
        assert_eq!(rows, [expected], "{sql}");
        assert!(region.is_none(), "{sql}");
    }
}

#[test]
fn aggregates_depend_on_the_input_table_even_when_no_column_is_named() {
    let (_dir, mut conn, policy) = reader("", "");
    for (sql, expected) in [
        ("SELECT SUM(value) AS value FROM entries", 40),
        ("SELECT COUNT(*) AS value FROM entries", 2),
    ] {
        let (rows, region) = capture(&mut conn, &policy, sql);
        assert_eq!(rows, [expected]);
        let region = region.unwrap();
        assert!(region.contains_table("ENTRIES"));
        assert!(!region.contains_table("flags"));
    }
    let (_dir, mut conn, policy) = reader("", "CREATE TEMP TABLE entries(id INTEGER);");
    for (sql, expected) in [
        ("SELECT COUNT(*) AS value FROM entries", 0),
        ("SELECT COUNT(*) AS value FROM main.entries", 2),
    ] {
        let (rows, region) = capture(&mut conn, &policy, sql);
        assert_eq!(rows, [expected]);
        assert!(region.is_none());
    }
}

#[test]
fn schema_aliases_empty_names_and_view_aggregates_do_not_certify_a_read() {
    let (_dir, mut conn, policy) = reader(
        r#"CREATE TABLE ""(value INTEGER); INSERT INTO "" VALUES(17);
           CREATE VIEW summary AS SELECT SUM(value) AS value FROM entries;"#,
        "CREATE TEMP TABLE temp_only(id INTEGER);",
    );
    for (sql, expected) in [
        ("SELECT value FROM main.\"\"", 17),
        (
            "SELECT COUNT(*) AS value FROM main.sqlite_schema WHERE name='entries'",
            1,
        ),
        ("SELECT value FROM main.summary", 40),
        ("SELECT COUNT(*) AS value FROM temp_only", 0),
    ] {
        let (rows, region) = capture(&mut conn, &policy, sql);
        assert_eq!(rows, [expected], "{sql}");
        assert!(region.is_none(), "{sql}");
    }
}

#[test]
fn permission_to_read_values_does_not_imply_permission_to_inspect_the_table() {
    let (_dir, mut conn, policy) = reader("", "");
    let (rows, region) = capture(&mut conn, &policy, "SELECT value FROM main.extras");
    assert_eq!(rows, [32]);
    let region = region.unwrap();
    policy.revoke();
    conn.on_authorize(|action| match action {
        AuthorizerContext::Pragma(p) if p.name == Some("table_list") => AuthorizerDecision::Deny,
        _ => AuthorizerDecision::Allow,
    });
    assert_eq!(
        values(&mut conn, "SELECT value FROM main.extras").unwrap(),
        [32]
    );
    assert!(!region.ordinary_main_tables(&mut conn));
}

#[test]
fn damaged_recording_keeps_the_real_result_without_a_grant() {
    let (_dir, mut conn, policy) = reader("", "");
    let poisoned = std::panic::catch_unwind(|| {
        let _guard = policy.0.capture.lock().unwrap();
        panic!("interrupt the active recorder");
    });
    assert!(poisoned.is_err());
    let (rows, region) = capture(&mut conn, &policy, "SELECT value FROM main.extras");
    assert_eq!(rows, [32]);
    assert!(region.is_none());
    assert!(!policy.active());
}

#[test]
fn an_oversized_table_union_never_drops_its_last_dependency() {
    use std::fmt::Write as _;
    let mut schema = String::new();
    let selects: Vec<_> = (0..33)
        .map(|i| {
            write!(schema, "CREATE TABLE part{i}(value INTEGER);").unwrap();
            format!("SELECT value FROM part{i}")
        })
        .collect();
    let (_dir, mut conn, policy) = reader(&schema, "");
    assert!(
        capture(&mut conn, &policy, &selects.join(" UNION ALL "))
            .1
            .is_none()
    );
    let mut full = capture(&mut conn, &policy, &selects[..32].join(" UNION ALL "))
        .1
        .unwrap();
    let repeated = format!(
        "{} UNION ALL {}",
        selects[..32].join(" UNION ALL "),
        selects[0]
    );
    let exact = capture(&mut conn, &policy, &repeated).1.unwrap();
    assert!(exact.contains_table("part31"));
    assert!(!exact.contains_table("part32"));
    full.union(exact.clone());
    assert!(!full.contains_table("unrelated"));
    full.union(capture(&mut conn, &policy, &selects[32]).1.unwrap());
    assert!(full.contains_table("unrelated"));
    let mut known = exact.clone();
    known.union(full);
    known.union(exact);
    assert!(known.contains_table("unrelated"));
}

#[test]
fn losing_permission_during_schema_inspection_preserves_values_but_not_the_region() {
    let (_dir, mut conn, policy) = reader("", "");
    let revoke = policy.clone();
    conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
        if let InstrumentationEvent::StartQuery { query, .. } = event
            && query.to_string().contains("PRAGMA table_list(")
        {
            revoke.revoke();
        }
    });
    let (rows, region) = capture(&mut conn, &policy, "SELECT value FROM main.extras");
    assert_eq!(rows, [32]);
    assert!(region.is_none());
    assert!(!policy.active());
}

#[test]
fn reading_without_a_snapshot_cannot_supply_a_region() {
    let (_dir, mut conn, policy) = reader("", "");
    let (rows, region) = policy
        .record_read(&mut conn, |conn| {
            values(conn, "SELECT value FROM main.extras")
        })
        .unwrap();
    assert_eq!(rows, [32]);
    assert!(region.is_none());
    assert!(policy.active());
}

#[test]
fn a_cached_rollback_cannot_certify_rows_from_the_ended_snapshot() {
    use diesel::connection::SimpleConnection as _;
    use diesel::query_builder::{AstPass, QueryFragment, QueryId};
    use diesel::query_dsl::methods::ExecuteDsl;
    use diesel::sqlite::Sqlite;

    // SQLite authorises the prepare, not each execution of this statement.
    #[derive(QueryId)]
    struct Rollback;

    impl QueryFragment<Sqlite> for Rollback {
        fn walk_ast<'b>(&'b self, mut pass: AstPass<'_, 'b, Sqlite>) -> diesel::QueryResult<()> {
            pass.push_sql("ROLLBACK");
            Ok(())
        }
    }

    let (_dir, mut conn, policy) = reader("", "");
    conn.batch_execute("BEGIN").unwrap();
    ExecuteDsl::execute(Rollback, &mut conn).unwrap();
    conn.batch_execute("BEGIN").unwrap();
    assert!(policy.pin(&mut conn).unwrap());
    let (rows, region) = policy
        .record_read(&mut conn, |conn| {
            let rows = values(conn, "SELECT value FROM main.extras")?;
            ExecuteDsl::execute(Rollback, conn)?;
            Ok(rows)
        })
        .unwrap();
    assert_eq!(rows, [32]);
    assert!(
        policy.active(),
        "a fresh ROLLBACK prepare would revoke custody"
    );
    assert!(connection::pinned_epoch(&mut conn).is_none());
    assert!(region.is_none());
}

#[test]
fn a_connection_setting_executes_normally_but_ends_future_tracking() {
    use diesel::connection::SimpleConnection;

    let (_dir, mut conn, policy) = reader("", "");
    let ((), region) = policy
        .record_read(&mut conn, |conn| {
            conn.batch_execute("PRAGMA reverse_unordered_selects = ON")?;
            Ok(())
        })
        .unwrap();
    assert!(region.is_none());
    assert!(!policy.active());
    assert_eq!(
        values(
            &mut conn,
            "SELECT reverse_unordered_selects AS value FROM pragma_reverse_unordered_selects"
        )
        .unwrap(),
        [1]
    );
}

#[test]
fn reuse_of_a_bind_free_diesel_statement_is_not_a_fresh_prepare() {
    let (_dir, mut conn, policy) = reader("", "");
    let query = |conn: &mut SqliteConnection| -> ReadResult<Vec<i32>> {
        Ok(entries::table
            .select(entries::value)
            .order(entries::id)
            .load(conn)?)
    };
    transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        assert_eq!(query(conn)?, [16, 24]);
        let (rows, region) = policy.record_read(conn, query)?;
        assert_eq!(rows, [16, 24]);
        assert!(region.is_none());
        Ok(())
    })
    .unwrap()
    .unwrap();
}

#[test]
fn revocation_or_a_replacement_denying_policy_cannot_grant_a_read() {
    let (_dir, mut conn, policy) = reader("", "");
    transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        policy.revoke();
        let (rows, region) = policy.record_read(conn, |c| values(c, "SELECT value FROM extras"))?;
        assert_eq!(rows, [32]);
        assert!(region.is_none());
        Ok(())
    })
    .unwrap()
    .unwrap();

    let (_other, mut conn, policy) = reader("", "");
    let denied = transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        conn.on_authorize(|event| match event {
            AuthorizerContext::Read(read) if read.table == Some("extras") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        policy.record_read(conn, |c| values(c, "SELECT value FROM extras"))
    })
    .unwrap();
    assert_eq!(denied.unwrap_err().kind(), crate::ErrorKind::Query);
}
