//! Reads the same instant as whole Unix seconds or a fractional Julian day.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use diesel::{
    deserialize::{self, FromSql},
    prelude::*,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{BigInt, Double, Integer, Nullable},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadResult};
use rusqlite::Connection;

// Julian days begin at noon. Midnight UTC on 1970-01-01 is this half-day.
const EPOCH_DAY: f64 = 2_440_587.5;
const SECONDS_PER_DAY: f64 = 86_400.0;

#[derive(Debug, PartialEq, Eq)]
struct UnixSeconds(SystemTime);

impl ToSql<BigInt, Sqlite> for UnixSeconds {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        // Drop the fractional magnitude before applying its sign, including
        // for instants less than one second before the epoch.
        let seconds = match self.0.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::from(after.as_secs()),
            Err(before) => -i128::from(before.duration().as_secs()),
        };
        out.set_value(i64::try_from(seconds)?);
        Ok(IsNull::No)
    }
}

impl FromSql<BigInt, Sqlite> for UnixSeconds {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Long) {
            return Err("Unix seconds require INTEGER".into());
        }
        let seconds = bytes.read_long();
        epoch_offset(
            seconds.is_negative(),
            Duration::from_secs(seconds.unsigned_abs()),
        )
        .map(Self)
    }
}

#[derive(Debug)]
struct JulianDay(SystemTime);

impl ToSql<Double, Sqlite> for JulianDay {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        let seconds = match self.0.duration_since(UNIX_EPOCH) {
            Ok(after) => after.as_secs_f64(),
            Err(before) => -before.duration().as_secs_f64(),
        };
        out.set_value(EPOCH_DAY + seconds / SECONDS_PER_DAY);
        Ok(IsNull::No)
    }
}

impl FromSql<Double, Sqlite> for JulianDay {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Double) {
            return Err("Julian day requires REAL".into());
        }
        let seconds = (bytes.read_double() - EPOCH_DAY) * SECONDS_PER_DAY;
        let magnitude = Duration::try_from_secs_f64(seconds.abs())?;
        epoch_offset(seconds.is_sign_negative(), magnitude).map(Self)
    }
}

fn epoch_offset(negative: bool, magnitude: Duration) -> deserialize::Result<SystemTime> {
    let instant = if negative {
        UNIX_EPOCH.checked_sub(magnitude)
    } else {
        UNIX_EPOCH.checked_add(magnitude)
    };
    instant.ok_or_else(|| "instant is outside the host's SystemTime range".into())
}

#[derive(Debug, QueryableByName)]
struct Dates {
    #[diesel(sql_type = Nullable<BigInt>)]
    unix_s: Option<UnixSeconds>,
    #[diesel(sql_type = Nullable<Double>)]
    julian: Option<JulianDay>,
}

impl Dates {
    fn check(&self, whole: SystemTime, fractional: SystemTime, tolerance: Duration) {
        assert_eq!(self.unix_s, Some(UnixSeconds(whole)));
        let actual = self.julian.as_ref().unwrap().0;
        let difference = actual
            .duration_since(fractional)
            .unwrap_or_else(|before| before.duration());
        assert!(
            difference <= tolerance,
            "Julian instant differs by {difference:?}"
        );
    }
}

const COLUMNS: &str = "SELECT unix_s, julian FROM dates WHERE id=?";
const DOCUMENT: &str = "SELECT json_extract(doc,'$.at.unix') AS unix_s,
    json_extract(doc,'$.at.julian') AS julian FROM dates WHERE id=?";

fn fetch(db: &Database, projection: &'static str, id: i32) -> ReadResult<Dates> {
    block_on(db.read_with(move |conn| {
        Ok(diesel::sql_query(projection)
            .bind::<Integer, _>(id)
            .get_result(conn)?)
    }))
}

fn insert(db: &Database, id: i32, date: Option<SystemTime>) {
    block_on(db.write(move |conn| {
        diesel::sql_query(
            "INSERT INTO dates(id,unix_s,julian,doc) VALUES
             (?1,?2,?3,json_object('at',json_object('unix',?2,'julian',?3)))",
        )
        .bind::<Integer, _>(id)
        .bind::<Nullable<BigInt>, _>(date.map(UnixSeconds))
        .bind::<Nullable<Double>, _>(date.map(JulianDay))
        .execute(conn)
    }))
    .unwrap();
}

fn fixture(dir: &tempfile::TempDir) -> (Database, Connection) {
    let path = dir.path().join("dates.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE dates(id INTEGER PRIMARY KEY, unix_s INTEGER, julian REAL, doc TEXT NOT NULL)"
    ).unwrap();
    (block_on(Database::open(path)).unwrap(), oracle)
}

#[test]
fn signed_fractional_instants_keep_their_units_in_columns_and_json() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = fixture(&dir);
    let subsecond = Duration::from_millis(750);
    let second = Duration::from_secs(1);
    for (id, instant, expected_seconds, iso, whole) in [
        (
            1,
            UNIX_EPOCH - second - subsecond,
            -1,
            "1969-12-31T23:59:58.250Z",
            UNIX_EPOCH - second,
        ),
        (
            2,
            UNIX_EPOCH - subsecond,
            0,
            "1969-12-31T23:59:59.250Z",
            UNIX_EPOCH,
        ),
        (
            3,
            UNIX_EPOCH + subsecond,
            0,
            "1970-01-01T00:00:00.750Z",
            UNIX_EPOCH,
        ),
        (
            4,
            UNIX_EPOCH + second + subsecond,
            1,
            "1970-01-01T00:00:01.750Z",
            UNIX_EPOCH + second,
        ),
    ] {
        insert(&db, id, Some(instant));
        let (storage, seconds, julian, expected_day): (bool, i64, f64, f64) = oracle
            .query_row(
                "SELECT typeof(unix_s)='integer' AND typeof(julian)='real' AND typeof(doc)='text'
                 AND json_type(doc,'$.at.unix')='integer' AND json_type(doc,'$.at.julian')='real',
                 unix_s, julian, julianday(?1) FROM dates WHERE id=?2",
                (iso, id),
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert!(storage);
        assert_eq!(seconds, expected_seconds);
        // One binary64 step near the epoch is about 40 microseconds.
        assert!((julian - expected_day).abs() <= 5e-10);
        fetch(&db, COLUMNS, id)
            .unwrap()
            .check(whole, instant, Duration::from_micros(50));
        // The intervening decimal JSON text can round the last few digits.
        fetch(&db, DOCUMENT, id)
            .unwrap()
            .check(whole, instant, Duration::from_millis(1));
    }
    insert(&db, 5, None);
    for projection in [COLUMNS, DOCUMENT] {
        let null = fetch(&db, projection, 5).unwrap();
        assert!(null.unix_s.is_none() && null.julian.is_none());
    }
    let nulls: bool = oracle
        .query_row(
            "SELECT unix_s IS NULL AND julian IS NULL AND json_type(doc,'$.at.unix')='null'
         AND json_type(doc,'$.at.julian')='null' FROM dates WHERE id=5",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(nulls);
    block_on(db.close()).unwrap();
}

#[test]
fn installed_numeric_dates_decode_and_malformed_non_null_values_fail() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = fixture(&dir);
    oracle
        .execute_batch(
            r#"INSERT INTO dates VALUES
         (1,-43200,2440587.0,'{"at":{"unix":-43200,"julian":2440587.0}}'),
         (2,43200,2440588.0,'{"at":{"unix":43200,"julian":2440588.0}}'),
         (3,'bad',2440587.5,'{"at":{"unix":"0","julian":2440587.5}}'),
         (4,0,'bad','{"at":{"unix":0,"julian":"2440587.5"}}'),
         (5,0,1.0e999,'{"at":{"unix":0,"julian":1e999}}');"#,
        )
        .unwrap();
    let half_day = Duration::from_hours(12);
    for projection in [COLUMNS, DOCUMENT] {
        for (id, expected) in [(1, UNIX_EPOCH - half_day), (2, UNIX_EPOCH + half_day)] {
            fetch(&db, projection, id)
                .unwrap()
                .check(expected, expected, Duration::ZERO);
        }
        for malformed in [3, 4, 5] {
            assert_eq!(
                fetch(&db, projection, malformed).unwrap_err().kind(),
                ErrorKind::Query
            );
        }
    }
    block_on(db.close()).unwrap();
}
