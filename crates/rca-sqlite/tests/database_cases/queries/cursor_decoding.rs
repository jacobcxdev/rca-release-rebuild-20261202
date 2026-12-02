//! Uses Diesel's connection-local statement cache and opt-in field decoders through RCA.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use diesel::{
    connection::{DefaultLoadingMode, InstrumentationEvent, SimpleConnection},
    deserialize::{self, FromSql, FromSqlRow},
    prelude::*,
    sql_types::{BigInt, Nullable, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, QueryState, ReadResult, Request};

diesel::table! {
    cache_entries (id) { id -> Integer, list -> Text, }
}

#[test]
fn a_partly_consumed_statement_rebinds_both_inputs_on_cached_eager_reads() {
    let insertions = Arc::new(AtomicUsize::new(0));
    let events = Arc::clone(&insertions);
    let db = block_on(
        Database::temporary()
            .configure_connections(move |conn| {
                let events = Arc::clone(&events);
                conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
                    if let InstrumentationEvent::CacheQuery { sql, .. } = event
                        && sql.starts_with("SELECT")
                        && sql.contains("cache_entries")
                    {
                        events.fetch_add(1, Ordering::Relaxed);
                    }
                });
                Ok::<_, diesel::result::Error>(())
            })
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE cache_entries(id INTEGER PRIMARY KEY, list TEXT NOT NULL);
             INSERT INTO cache_entries VALUES(1,'home'),(2,'work'),(3,'home'),(4,'work');",
                )
            })
            .open(),
    )
    .unwrap();
    let select = |name: &'static str, minimum: i32| {
        cache_entries::table
            .filter(cache_entries::list.eq(name))
            .filter(cache_entries::id.ge(minimum))
            .order(cache_entries::id)
            .select(cache_entries::id)
    };
    let first = block_on(db.read_with(move |conn| {
        let mut rows = select("home", 1).load_iter::<i32, DefaultLoadingMode>(conn)?;
        Ok(rows.next().transpose()?)
    }))
    .unwrap();
    assert_eq!(first, Some(1)); // Leave id 3 unread.
    let ids = |name: &'static str, minimum| {
        block_on(db.read_with(move |conn| Ok(select(name, minimum).load::<i32>(conn)?))).unwrap()
    };
    assert_eq!(ids("work", 3), [4]);
    assert_eq!(ids("absent", 1), Vec::<i32>::new());
    assert_eq!(ids("home", 1), [1, 3]);

    // Affected-row counts belong to the statement. The next read uses the
    // same cached shape, but a new snapshot includes the committed update.
    let rename = |id| {
        block_on(db.write(move |conn| {
            diesel::update(cache_entries::table.find(id))
                .set(cache_entries::list.eq("work"))
                .execute(conn)
        }))
        .unwrap()
    };
    assert_eq!(rename(99), 0);
    assert_eq!(rename(3), 1);
    assert_eq!(ids("home", 1), [1]);
    assert_eq!(ids("work", 2), [2, 3, 4]);
    assert_eq!(insertions.load(Ordering::Relaxed), 1);
    block_on(db.close()).unwrap();
}

diesel::table! {
    events (id) { id -> Integer, millis -> Nullable<Text>, }
}

// This installed schema stores unsigned milliseconds since 1970 as decimal
// TEXT so that it can represent the full u64 range, not just SQLite INTEGER.
#[derive(Debug, PartialEq, Eq, FromSqlRow)]
#[diesel(sql_type = Text)]
struct EpochMillis(u64);

impl FromSql<Text, Sqlite> for EpochMillis {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("epoch milliseconds require TEXT".into());
        }
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        Ok(Self(text.parse()?))
    }
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn whole_seconds(millis: Nullable<Text>) -> Nullable<BigInt>;
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ById(i32);

impl Request for ById {
    type Output = Option<EpochMillis>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(events::table
            .find(self.0)
            .select(events::millis)
            .first(conn)?)
    }
}

#[test]
fn rows_and_function_arguments_reject_bad_epoch_values_before_publishing_a_new_answer() {
    // Invalid UTF-8 or an unpaired UTF-16 high surrogate, in file byte order.
    for (encoding, malformed) in [("UTF-8", "FF"), ("UTF-16le", "00D8"), ("UTF-16be", "D800")] {
        check_epoch_values(encoding, malformed);
    }
}

fn check_epoch_values(encoding: &str, malformed: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle.pragma_update(None, "encoding", encoding).unwrap();
    oracle
        .execute_batch(&format!(
            "CREATE TABLE events(id INTEGER PRIMARY KEY, millis);
             INSERT INTO events VALUES(1,'0'),(2,'18446744073709551615'),(3,NULL),
              (4,'18446744073709551616'),(5,'-1'),(6,CAST(X'{malformed}' AS TEXT)),(7,X'37'),(8,42);"
        ))
        .unwrap();
    let installed: String = oracle
        .pragma_query_value(None, "encoding", |row| row.get(0))
        .unwrap();
    assert_eq!(installed, encoding);
    let stored: String = oracle
        .query_row(
            "SELECT hex(CAST(millis AS BLOB)) FROM events WHERE id=6",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, malformed);

    let db = block_on(
        Database::builder(path)
            .configure_connections(|conn| {
                whole_seconds_utils::register_impl(conn, |value: Option<EpochMillis>| {
                    // Even u64::MAX milliseconds contains fewer than i64::MAX whole seconds.
                    value.map(|v| i64::try_from(v.0 / 1_000).unwrap())
                })
            })
            .open(),
    )
    .unwrap();
    let seconds = |id| {
        block_on(db.read_with(move |conn| {
            Ok(events::table
                .find(id)
                .select(whole_seconds(events::millis))
                .first::<Option<i64>>(conn)?)
        }))
    };
    for (id, value, whole) in [
        (1, Some(0), Some(0)),
        (2, Some(u64::MAX), Some(18_446_744_073_709_551)),
        (3, None, None),
    ] {
        assert_eq!(block_on(db.read(ById(id))).unwrap(), value.map(EpochMillis));
        assert_eq!(seconds(id).unwrap(), whole);
    }
    for id in 4..=8 {
        assert_eq!(
            block_on(db.read(ById(id))).unwrap_err().kind(),
            ErrorKind::Query
        );
        assert_eq!(seconds(id).unwrap_err().kind(), ErrorKind::Query);
    }
    // SQLite's ordinary cast saturates the overflowing decimal rather than rejecting it.
    let coerced = block_on(db.read_with(|conn| {
        Ok(
            diesel::dsl::sql::<BigInt>("SELECT CAST(millis AS INTEGER) FROM events WHERE id=4")
                .get_result::<i64>(conn)?,
        )
    }))
    .unwrap();
    assert_eq!(coerced, i64::MAX);

    let mut live = block_on(db.observe(ById(2))).unwrap();
    let old = Arc::new(Some(EpochMillis(u64::MAX)));
    assert_eq!(
        block_on(live.next()),
        Some(QueryState::Ready(Arc::clone(&old)))
    );
    let rejected = crate::next_after(&mut live, || {
        block_on(db.write(|conn| {
            conn.batch_execute(
                "UPDATE events SET millis=(SELECT millis FROM events WHERE id=6) WHERE id=2",
            )
        }))
        .unwrap();
    });
    let QueryState::Failed(error, Some(previous)) = rejected else {
        panic!("expected the decode failure and last good timestamp")
    };
    assert_eq!(error.kind(), ErrorKind::Query);
    assert_eq!(previous, old);
    block_on(db.close()).unwrap();
}
