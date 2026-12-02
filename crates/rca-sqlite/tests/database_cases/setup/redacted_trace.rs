//! Captures Diesel statement outcomes without formatting queries, errors, or connection events.

use diesel::{
    connection::{Instrumentation, InstrumentationEvent, SimpleConnection},
    prelude::*,
    result::{DatabaseErrorKind, Error as DieselError},
    sql_types::Text,
};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};

use crate::Native;

#[derive(Default)]
struct Trace(Option<Vec<&'static str>>);

impl Instrumentation for Trace {
    fn on_connection_event(&mut self, event: InstrumentationEvent<'_>) {
        let Some(events) = &mut self.0 else { return };
        events.push(match event {
            InstrumentationEvent::StartQuery { .. } => "start",
            InstrumentationEvent::FinishQuery { error: None, .. } => "ok",
            InstrumentationEvent::FinishQuery { error: Some(_), .. } => "failed",
            _ => return,
        });
    }
}

fn trace(conn: &mut SqliteConnection) -> &mut Trace {
    conn.instrumentation().downcast_mut().unwrap()
}

/// Isolates an application statement from the owner's transaction and monitoring queries.
fn statement<T>(
    conn: &mut SqliteConnection,
    expected: &'static str,
    run: impl FnOnce(&mut SqliteConnection) -> QueryResult<T>,
) -> QueryResult<T> {
    trace(conn).0 = Some(Vec::new());
    let result = run(conn);
    assert_eq!(trace(conn).0.take().unwrap(), ["start", expected]);
    result
}

#[test]
fn managed_handles_trace_bound_statements_without_logging_private_values() {
    const PRIVATE: &str = "private-bound-title";
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("private-path.sqlite"))
            .create_if_missing(true)
            .configure_connections(|conn| {
                conn.set_instrumentation(Trace::default());
                Ok::<_, DieselError>(())
            })
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE private_entries(id INTEGER PRIMARY KEY, title TEXT UNIQUE)",
                )
            })
            .open(),
    )
    .unwrap();

    let insert = |conn: &mut SqliteConnection| {
        diesel::sql_query("INSERT INTO private_entries(title) VALUES (?)")
            .bind::<Text, _>(PRIVATE)
            .execute(conn)
    };
    assert_eq!(
        block_on(db.write(move |conn| statement(conn, "ok", insert))).unwrap(),
        1
    );
    let read = block_on(db.read_with(|conn| {
        Ok(statement(conn, "ok", |conn| {
            diesel::sql_query("SELECT id AS value FROM private_entries WHERE title=?")
                .bind::<Text, _>(PRIVATE)
                .get_result::<Native>(conn)
        })?)
    }))
    .unwrap();
    assert_eq!(read.value, 1);

    let error = block_on(db.write(move |conn| statement(conn, "failed", insert))).unwrap_err();
    let WriteError::Rejected(DieselError::DatabaseError(DatabaseErrorKind::UniqueViolation, cause)) =
        error
    else {
        panic!("expected a rejected unique constraint")
    };
    // The caller can inspect this detail, but the recorded event contained only "failed".
    assert!(cause.message().contains("private_entries.title"));
    block_on(db.close()).unwrap();
}
