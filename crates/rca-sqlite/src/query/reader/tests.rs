//! Checks which prepared statements and read regions can be reused by a fetch.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use diesel::connection::{InstrumentationEvent, SimpleConnection};
use diesel::prelude::*;
use diesel::sql_types::Integer;
use diesel::sqlite::{AuthorizerContext, AuthorizerDecision};

use super::{PassMemo, QueryReader};
use crate::{ErrorKind, ReaderPolicySlot};

diesel::table! { samples(id) { id -> Integer, value -> Integer, } }

/// Diesel's cache veto takes precedence over a static type identifier.
struct SometimesCached(bool);

impl diesel::query_builder::Query for SometimesCached {
    type SqlType = diesel::sql_types::Integer;
}
impl diesel::query_builder::SelectQuery for SometimesCached {
    type SqlType = diesel::sql_types::Integer;
}
impl diesel::query_builder::QueryId for SometimesCached {
    type QueryId = Self;
}
impl diesel::query_builder::QueryFragment<diesel::sqlite::Sqlite> for SometimesCached {
    fn walk_ast<'b>(
        &'b self,
        mut pass: diesel::query_builder::AstPass<'_, 'b, diesel::sqlite::Sqlite>,
    ) -> diesel::QueryResult<()> {
        if self.0 {
            pass.unsafe_to_cache_prepared();
            pass.push_sql("SELECT value FROM peers");
        } else {
            pass.push_sql("SELECT value FROM samples WHERE id=1");
        }
        Ok(())
    }
}

#[test]
fn pass_reuses_statement_inputs_but_reads_each_new_bind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("samples.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute(
        "CREATE TABLE samples(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
        INSERT INTO samples VALUES (1, 11), (2, 22), (3, 33);
        CREATE TABLE peers(value INTEGER NOT NULL); INSERT INTO peers VALUES(88);",
    )
    .unwrap();
    let mut installed = None;
    let policy = ReaderPolicySlot {
        conn: &mut conn,
        installed: &mut installed,
    }
    .install_transparent();
    let queries = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&queries);
    conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
        if let InstrumentationEvent::StartQuery { query, .. } = event
            && query.to_string().contains("PRAGMA table_list(")
        {
            seen.fetch_add(1, Ordering::Relaxed);
        }
    });
    let query = |id: i32| samples::table.find(id).select(samples::value);
    // The statement exists in Diesel's cache before any region is known.
    assert_eq!(query(1).get_result::<i32>(&mut conn).unwrap(), 11);
    let memo = PassMemo::default();
    let first_epoch = crate::transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        let epoch = crate::connection::pinned_epoch(conn).unwrap();
        for (id, expected, inspections) in [(2, 22, 1), (3, 33, 1), (1, 11, 2)] {
            if id == 1 {
                // Starting another pass cannot revive the first memo at the same epoch.
                memo.clear();
            }
            let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
            assert_eq!(reader.one::<i32>(query(id))?, expected);
            assert!(reader.into_region().unwrap().contains_table("samples"));
            assert_eq!(queries.load(Ordering::Relaxed), inspections);
        }
        for (uncached, expected, table) in [(false, 11, "samples"), (true, 88, "peers")] {
            let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
            assert_eq!(reader.one::<i32>(SometimesCached(uncached))?, expected);
            assert!(reader.into_region().unwrap().contains_table(table));
        }
        // These fragments have the same Rust type, but different input tables.
        for (sql, expected, table, unrelated) in [
            (
                "(SELECT value FROM samples WHERE id=2)",
                22,
                "samples",
                "peers",
            ),
            ("(SELECT value FROM peers)", 88, "peers", "samples"),
        ] {
            let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
            let query = diesel::select(diesel::dsl::sql::<Integer>(sql));
            assert_eq!(reader.one::<i32>(query)?, expected);
            let region = reader.into_region().unwrap();
            assert!(region.contains_table(table));
            assert!(!region.contains_table(unrelated));
        }
        let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
        assert_eq!(reader.one::<i32>(query(1))?, 11);
        let inspections = queries.load(Ordering::Relaxed);
        // A successful constant-only select cannot certify a table for this fetch.
        assert_eq!(
            reader.one::<i32>(diesel::select(7_i32.into_sql::<Integer>()))?,
            7
        );
        assert!(reader.into_region().is_none());
        let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
        assert_eq!(reader.one::<i32>(query(3))?, 33);
        assert!(reader.into_region().unwrap().contains_table("samples"));
        assert_eq!(queries.load(Ordering::Relaxed), inspections + 1);
        Ok(epoch)
    })
    .unwrap()
    .unwrap();

    rusqlite::Connection::open(path)
        .unwrap()
        .execute("UPDATE samples SET value=44 WHERE id=3", [])
        .unwrap();
    crate::transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        let epoch = crate::connection::pinned_epoch(conn).unwrap();
        assert_ne!(epoch, first_epoch);
        // Neither the statement type nor its bind changed. The snapshot did.
        let inspections = queries.load(Ordering::Relaxed);
        let mut reader = QueryReader::with_pass(conn, &policy, &memo, epoch);
        assert_eq!(reader.one::<i32>(query(3))?, 44);
        assert!(reader.into_region().unwrap().contains_table("samples"));
        assert_eq!(queries.load(Ordering::Relaxed), inspections + 1);
        Ok(())
    })
    .unwrap()
    .unwrap();
}

#[test]
fn caught_query_errors_keep_the_fetch_broad() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("samples.sqlite");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute(
        "CREATE TABLE samples(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
         INSERT INTO samples VALUES(1, 42);",
    )
    .unwrap();
    let mut installed = None;
    let policy = ReaderPolicySlot {
        conn: &mut conn,
        installed: &mut installed,
    }
    .install_transparent();
    let value = |id: i32| samples::table.find(id).select(samples::value);
    crate::transaction::read(&mut conn, |conn| {
        assert!(policy.pin(conn)?);
        for grant in [Some(&policy), None] {
            let mut reader = QueryReader::new(conn, grant);
            assert_eq!(reader.one::<i32>(value(1))?, 42);
            // Debug output must not disclose the reader's recorded table names.
            assert_eq!(format!("{reader:?}"), "QueryReader { .. }");
            let invalid = samples::table.select(diesel::dsl::sql::<Integer>("absent_column"));
            assert_eq!(
                reader.load::<i32>(invalid).unwrap_err().kind(),
                ErrorKind::Query
            );
            assert_eq!(reader.load::<i32>(value(1))?, [42]);
            assert!(reader.into_region().is_none());

            let mut reader = QueryReader::new(conn, grant);
            assert_eq!(
                reader.one::<i32>(value(2)).unwrap_err().kind(),
                ErrorKind::NotFound
            );
            assert_eq!(reader.one::<i32>(value(1))?, 42);
            assert!(reader.into_region().is_none());
        }
        Ok(())
    })
    .unwrap()
    .unwrap();
}

#[test]
fn fallback_uses_diesels_warm_statement_with_each_new_bind() {
    for revoked in [false, true] {
        let mut conn = SqliteConnection::establish(":memory:").unwrap();
        conn.batch_execute(
            "CREATE TABLE samples(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
             INSERT INTO samples VALUES (1, 10), (2, 20), (3, 30);",
        )
        .unwrap();
        let mut installed = None;
        if revoked {
            ReaderPolicySlot {
                conn: &mut conn,
                installed: &mut installed,
            }
            .install_transparent()
            .revoke();
        }

        let inserts = Arc::new(AtomicUsize::new(0));
        let events = Arc::clone(&inserts);
        conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
            if matches!(event, InstrumentationEvent::CacheQuery { .. }) {
                events.fetch_add(1, Ordering::Relaxed);
            }
        });
        let reads = Arc::new(AtomicUsize::new(0));
        let prepared = Arc::clone(&reads);
        conn.on_authorize(move |event| {
            if matches!(event, AuthorizerContext::Read(read) if read.table == Some("samples") && read.column == Some("value")) {
                prepared.fetch_add(1, Ordering::Relaxed);
            }
            AuthorizerDecision::Allow
        });

        let query = |id: i32| samples::table.find(id).select(samples::value);
        assert_eq!(query(1).get_result::<i32>(&mut conn).unwrap(), 10);
        let mut reader = QueryReader::new(&mut conn, installed.as_ref());
        assert_eq!(reader.one::<i32>(query(2)).unwrap(), 20);
        assert_eq!(reader.load::<i32>(query(3)).unwrap(), [30]);
        assert_eq!(inserts.load(Ordering::Relaxed), 1);
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        // A runtime SQL fragment has no reusable shape. Never give it a static cache key.
        for (fragment, expected) in [("value", 10), ("value + 1", 11)] {
            let select = samples::table
                .find(1)
                .select(diesel::dsl::sql::<diesel::sql_types::Integer>(fragment));
            assert_eq!(reader.one::<i32>(select).unwrap(), expected);
        }
        assert_eq!(inserts.load(Ordering::Relaxed), 1);
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        assert!(reader.into_region().is_none());
    }
}
