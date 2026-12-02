//! Checks application-defined representations at the bind, lookup, and live decoding boundaries.

use std::{collections::HashMap, error::Error as _, fmt, num::TryFromIntError};

use diesel::{
    deserialize::{self, FromSql, FromSqlRow},
    expression::AsExpression,
    prelude::*,
    result::Error as DieselError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{BigInt, Integer, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, QueryState, ReadResult, Request, WriteError};
use rusqlite::Connection;

include!("ticket_lookup.rs");
use ticket_model::{ProjectId, TicketId, tickets};

#[derive(Debug, QueryableByName)]
struct Limits {
    #[diesel(sql_type = Integer)]
    lower: crate::Checked,
    #[diesel(sql_type = Integer)]
    upper: crate::Checked,
}

fn decode_cause(error: &rca_sqlite::ReadError) -> &(dyn std::error::Error + Send + Sync + 'static) {
    assert_eq!(error.kind(), ErrorKind::Query);
    let Some(DieselError::DeserializationError(cause)) =
        error.source().and_then(|e| e.downcast_ref::<DieselError>())
    else {
        panic!("expected Diesel's decoding error");
    };
    cause.as_ref()
}

#[test]
fn a_checked_named_pair_distinguishes_missing_null_and_out_of_range() {
    let db = block_on(Database::temporary().open()).unwrap();
    let pair = |statement: &'static str| {
        block_on(
            db.read_with(move |conn| Ok(diesel::sql_query(statement).get_result::<Limits>(conn)?)),
        )
    };
    let bounds = pair("SELECT 2147483647 AS upper, -2147483648 AS lower").unwrap();
    assert_eq!((bounds.lower.0, bounds.upper.0), (i32::MIN, i32::MAX));

    for statement in [
        "SELECT -2147483649 AS lower, 0 AS upper",
        "SELECT 0 AS lower, 2147483648 AS upper",
    ] {
        let error = pair(statement).unwrap_err();
        assert!(decode_cause(&error).is::<TryFromIntError>());
    }
    let null = pair("SELECT 0 AS lower, NULL AS upper").unwrap_err();
    assert!(decode_cause(&null).is::<diesel::result::UnexpectedNullError>());

    let missing = pair("SELECT 0 AS lower").unwrap_err();
    assert!(
        decode_cause(&missing)
            .to_string()
            .contains("Column `upper` was not present")
    );
    block_on(db.close()).unwrap();
}

/// The app recognises two wire values; SQL NULL means no phase has been assigned.
#[derive(Debug, Copy, Clone, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = Text)]
pub(crate) enum Phase {
    Queued,
    Sent,
}

/// Retains unknown phase text for explicit source inspection, not ordinary logs.
#[derive(Debug)]
struct UnknownPhase(String);

impl fmt::Display for UnknownPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unrecognised ticket phase")
    }
}

impl std::error::Error for UnknownPhase {}

impl ToSql<Text, Sqlite> for Phase {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(match self {
            Self::Queued => "Q",
            Self::Sent => "S",
        });
        Ok(IsNull::No)
    }
}

impl FromSql<Text, Sqlite> for Phase {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("expected a text phase".into());
        }
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        match text.as_str() {
            "Q" => Ok(Self::Queued),
            "S" => Ok(Self::Sent),
            _ => Err(UnknownPhase(text).into()),
        }
    }
}

impl Request for TicketId {
    type Output = Option<(TicketId, Option<Phase>)>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(tickets::table
            .find(self)
            .select((tickets::id, tickets::phase))
            .get_result(conn)
            .optional()?)
    }
}

#[test]
fn tagged_lookup_preserves_text_and_reports_unknown_phases_without_losing_its_last_value() {
    for encoding in ["UTF-8", "UTF-16be"] {
        check_tagged_lookup(encoding);
    }
}

fn check_tagged_lookup(encoding: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tickets.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.pragma_update(None, "encoding", encoding).unwrap();
    oracle.execute_batch(
        "CREATE TABLE tickets(id TEXT PRIMARY KEY, project TEXT NOT NULL, previous TEXT, phase TEXT);
         INSERT INTO tickets VALUES('other', 'P', NULL, 'S');",
    ).unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let id = TicketId("de\u{301}pôt/研究's".into());
    let project = ProjectId(id.0.clone());
    let insert_id = id.clone();
    block_on(db.write(move |conn| {
        diesel::insert_into(tickets::table)
            .values((
                tickets::id.eq(&insert_id),
                tickets::project.eq(project),
                tickets::previous.eq(None::<TicketId>),
                tickets::phase.eq(Some(Phase::Queued)),
            ))
            .execute(conn)?;
        diesel::update(tickets::table.find(TicketId("other".into())))
            .set(tickets::previous.eq(Some(insert_id)))
            .execute(conn)
    }))
    .unwrap();

    let wire: (String, Vec<u8>, String) = oracle
        .query_row(
            "SELECT typeof(id), CAST(id AS BLOB), phase FROM tickets WHERE previous IS NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    let expected_bytes = if encoding == "UTF-8" {
        id.0.as_bytes().to_vec()
    } else {
        id.0.encode_utf16().flat_map(u16::to_be_bytes).collect()
    };
    assert_eq!(
        (wire.0.as_str(), wire.1, wire.2.as_str()),
        ("text", expected_bytes, "Q")
    );
    let (queued, previous) = block_on(db.read_with(|conn| {
        let queued = tickets::table
            .filter(tickets::phase.eq(Some(Phase::Queued)))
            .select(tickets::id)
            .load::<TicketId>(conn)?;
        let previous = tickets::table
            .order(tickets::id)
            .select(tickets::previous)
            .load::<Option<TicketId>>(conn)?;
        Ok((queued, previous))
    }))
    .unwrap();
    let local = HashMap::from([(id.clone(), "displayed")]);
    assert_eq!(queued.len(), 1);
    assert_eq!(local.get(&queued[0]), Some(&"displayed"));
    assert_eq!(previous, [None, Some(id.clone())]);

    let mut live = block_on(db.observe(id.clone())).unwrap();
    let expected = Some((id.clone(), Some(Phase::Queued)));
    assert!(matches!(block_on(live.next()), Some(QueryState::Ready(row)) if *row == expected));
    let changing_id = id.clone();
    let failed = crate::next_after(&mut live, || {
        block_on(db.write(move |conn| {
            diesel::update(tickets::table.find(changing_id))
                .set(tickets::phase.eq("FUTURE"))
                .execute(conn)
        }))
        .unwrap();
    });
    let QueryState::Failed(error, Some(saved)) = failed else {
        panic!("expected an invalid stored phase and the last good row")
    };
    assert_eq!(*saved, expected);
    assert_eq!(
        decode_cause(&error)
            .source()
            .unwrap()
            .downcast_ref::<UnknownPhase>()
            .unwrap()
            .0,
        "FUTURE"
    );
    let changing_id = id.clone();
    let cleared = crate::next_after(&mut live, || {
        block_on(db.write(move |conn| {
            diesel::update(tickets::table.find(changing_id))
                .set(tickets::phase.eq(None::<Phase>))
                .execute(conn)
        }))
        .unwrap();
    });
    assert!(matches!(cleared, QueryState::Ready(row) if *row == Some((id, None))));
    block_on(db.close()).unwrap();
}

diesel::table! {
    samples (reading) {
        reading -> BigInt,
        volume -> BigInt,
    }
}

mod narrow {
    diesel::table! { main.samples (reading) { reading -> BigInt, volume -> Integer, } }
}

#[test]
fn integer_projection_reports_overflow_and_recovers_without_losing_the_last_value() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("counts.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE samples(reading INTEGER PRIMARY KEY, volume INTEGER);
             INSERT INTO samples VALUES(1, 2147483647), (2, NULL),
                 (4, -2147483649), (5, 2147483648);",
        )
        .unwrap();
    let db = block_on(
        Database::builder(path)
            .track_keyed_updates()
            .install_reader_policy(|slot| {
                let _ = slot.install_transparent();
            })
            .open(),
    )
    .unwrap();
    let at = |id| rca_sqlite::by_key(narrow::samples::volume, id);
    assert_eq!(block_on(db.read(at(3))).unwrap(), None);
    let null = block_on(db.read(at(2))).unwrap_err();
    assert!(decode_cause(&null).is::<diesel::result::UnexpectedNullError>());
    for id in [4, 5] {
        let error = block_on(db.read(at(id))).unwrap_err();
        assert!(decode_cause(&error).is::<TryFromIntError>());
    }

    let mut live = block_on(db.observe(at(1))).unwrap();
    assert!(matches!(block_on(live.next()), Some(QueryState::Ready(v)) if *v == Some(i32::MAX)));
    let write = |value: i64| {
        let update = diesel::update(samples::table.find(1_i64)).set(samples::volume.eq(value));
        assert_eq!(block_on(db.execute_statement(update)).unwrap(), 1);
        let stored: i64 = oracle
            .query_row("SELECT volume FROM samples WHERE reading=1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(stored, value);
    };

    // Each invalid value has the same low 32 bits as the last good answer.
    for (previous, outside, recovered) in [
        (i32::MAX, i64::from(i32::MAX) + (1_i64 << 32), i32::MIN),
        (i32::MIN, i64::from(i32::MIN) - (1_i64 << 32), i32::MAX),
    ] {
        assert_eq!(block_on(db.read(at(1))).unwrap(), Some(previous));
        let QueryState::Failed(error, Some(saved)) =
            crate::next_after(&mut live, || write(outside))
        else {
            panic!("an out-of-range integer must not replace the last good answer");
        };
        assert_eq!(*saved, Some(previous));
        assert!(decode_cause(&error).is::<TryFromIntError>());
        let error = block_on(db.read(at(1))).unwrap_err();
        assert!(decode_cause(&error).is::<TryFromIntError>());

        let state = crate::next_after(&mut live, || write(i64::from(recovered)));
        assert!(matches!(state, QueryState::Ready(v) if *v == Some(recovered)));
    }
    block_on(db.close()).unwrap();
}

/// This database stores counts as nonnegative SQLite integers, not as text or blobs.
#[derive(Debug, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = BigInt)]
struct Volume(u64);

impl ToSql<BigInt, Sqlite> for Volume {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(i64::try_from(self.0)?);
        Ok(IsNull::No)
    }
}

impl FromSql<BigInt, Sqlite> for Volume {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Long) {
            return Err("expected an integer volume".into());
        }
        Ok(Self(u64::try_from(bytes.read_long())?))
    }
}

#[test]
fn integer_limits_round_trip_and_an_overflowing_binding_rolls_back_the_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("volumes.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE samples(reading INTEGER PRIMARY KEY, volume INTEGER NOT NULL DEFAULT 7)",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let maximum = i64::MAX.unsigned_abs();
    block_on(db.write(move |conn| {
        for (signed, count) in [(i64::MIN, 0), (i64::MAX, maximum)] {
            diesel::insert_into(samples::table)
                .values((
                    samples::reading.eq(signed),
                    samples::volume.eq(Volume(count)),
                ))
                .execute(conn)?;
        }
        Ok::<_, DieselError>(())
    }))
    .unwrap();
    let rows = block_on(db.read_with(|conn| {
        Ok(samples::table
            .order(samples::reading)
            .load::<(i64, Volume)>(conn)?)
    }))
    .unwrap();
    assert_eq!(rows, [(i64::MIN, Volume(0)), (i64::MAX, Volume(maximum))]);
    for overflow in [maximum + 1, u64::MAX] {
        let failure = block_on(db.write(move |conn| {
            diesel::update(samples::table.find(i64::MIN))
                .set(samples::volume.eq(3_i64))
                .execute(conn)?;
            diesel::insert_into(samples::table)
                .values((
                    samples::reading.eq(1_i64),
                    samples::volume.eq(Volume(overflow)),
                ))
                .execute(conn)
        }))
        .unwrap_err();
        let WriteError::Rejected(DieselError::SerializationError(cause)) = failure else {
            panic!("expected the original bind rejection, got {failure:?}")
        };
        assert!(cause.downcast_ref::<TryFromIntError>().is_some());
    }
    let stored = oracle
        .prepare("SELECT reading, volume, typeof(volume) FROM samples ORDER BY reading")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        stored,
        [
            (i64::MIN, 0, "integer".into()),
            (i64::MAX, i64::MAX, "integer".into())
        ]
    );

    oracle
        .execute("INSERT INTO samples VALUES(0, -1)", [])
        .unwrap();
    let error = block_on(db.read_with(|conn| {
        Ok(samples::table
            .find(0_i64)
            .select(samples::volume)
            .get_result::<Volume>(conn)?)
    }))
    .unwrap_err();
    assert!(
        decode_cause(&error)
            .source()
            .unwrap()
            .downcast_ref::<TryFromIntError>()
            .is_some()
    );
    block_on(db.close()).unwrap();
}

#[test]
fn native_flags_and_nullable_blobs_keep_their_storage_classes() {
    use diesel::sql_types::{Binary, Bool, Nullable};
    use rusqlite::types::Value;

    #[derive(QueryableByName)]
    struct Toggle {
        #[diesel(sql_type = Bool)]
        enabled: bool,
        #[diesel(sql_type = Nullable<Binary>)]
        attachment: Option<Vec<u8>>,
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flags.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE toggles(enabled INTEGER NOT NULL, attachment BLOB)")
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    block_on(db.write(|conn| {
        for (enabled, bytes) in [(false, None), (true, Some(b"".as_slice()))] {
            diesel::sql_query("INSERT INTO toggles VALUES (?, ?)")
                .bind::<Bool, _>(enabled)
                .bind::<Nullable<Binary>, _>(bytes)
                .execute(conn)?;
        }
        Ok::<_, DieselError>(())
    }))
    .unwrap();
    let query = "SELECT enabled, attachment FROM toggles ORDER BY rowid";
    let stored = oracle
        .prepare(query)
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, Value>(0)?, row.get::<_, Value>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        stored,
        [
            (Value::Integer(0), Value::Null),
            (Value::Integer(1), Value::Blob(vec![]))
        ]
    );
    let decoded = block_on(db.read_with(move |conn| {
        Ok(diesel::sql_query(query)
            .load::<Toggle>(conn)?
            .into_iter()
            .map(|row| (row.enabled, row.attachment))
            .collect::<Vec<_>>())
    }))
    .unwrap();
    assert_eq!(decoded, [(false, None), (true, Some(vec![]))]);
    block_on(db.close()).unwrap();
}
