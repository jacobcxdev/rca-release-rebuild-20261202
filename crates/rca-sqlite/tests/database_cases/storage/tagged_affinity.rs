//! Compares an installed SQLite type name with an application's tagged decoder.

use diesel::{
    deserialize::{self, FromSql, FromSqlRow},
    expression::{FallibleCastsTo, KnownCastSqlTypeName},
    prelude::*,
    query_builder::QueryId,
    sql_types::{Nullable, SqlType, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind};
use rusqlite::{Connection, types::Value};

#[derive(Debug, SqlType, QueryId)]
#[diesel(sqlite_type(name = "Long"))]
pub struct ParcelCode;

impl KnownCastSqlTypeName<Sqlite> for ParcelCode {
    // SQLite gives a declared type whose name contains INT integer affinity.
    const SQL_TYPE_NAME: &'static str = "PARCEL_INT";
}

impl FallibleCastsTo<ParcelCode> for Text {}

diesel::table! {
    use diesel::sql_types::{Integer, Nullable, Text};
    use super::ParcelCode;
    parcels(id) {
        id -> Integer,
        raw -> Nullable<Text>,
        stage -> Nullable<ParcelCode>,
    }
}

#[derive(Debug, Eq, PartialEq, FromSqlRow)]
#[diesel(sql_type = ParcelCode)]
enum Stage {
    Packed,
    Sent,
}

impl FromSql<ParcelCode, Sqlite> for Stage {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Long) {
            return Err("parcel stage is not an integer".into());
        }
        match bytes.read_long() {
            1 => Ok(Self::Packed),
            2 => Ok(Self::Sent),
            _ => Err("unknown parcel stage".into()),
        }
    }
}

#[test]
fn a_custom_integer_affinity_does_not_validate_the_domain_tag() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parcels.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE parcels(id INTEGER PRIMARY KEY, raw TEXT, stage PARCEL_INT);
         INSERT INTO parcels VALUES (1,'1','1'),(2,'99','99'),(3,NULL,NULL),(4,'2suffix','2suffix');",
    ).unwrap();
    let stored_and_cast = oracle
        .prepare("SELECT stage, CAST(raw AS PARCEL_INT) FROM parcels ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, Value>(0)?, row.get::<_, Value>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        stored_and_cast,
        [
            (Value::Integer(1), Value::Integer(1)),
            (Value::Integer(99), Value::Integer(99)),
            (Value::Null, Value::Null),
            (Value::Text("2suffix".to_owned()), Value::Integer(2)),
        ]
    );

    let db = block_on(Database::open(path)).unwrap();
    let fetch = |id, cast| {
        block_on(db.read_with(move |conn| {
            let row = parcels::table.find(id);
            let stage = if cast {
                row.select(parcels::raw.fallible_cast::<Nullable<ParcelCode>>())
                    .get_result::<Option<Stage>>(conn)?
            } else {
                row.select(parcels::stage)
                    .get_result::<Option<Stage>>(conn)?
            };
            Ok(stage)
        }))
    };
    for cast in [false, true] {
        assert_eq!(fetch(1, cast).unwrap(), Some(Stage::Packed));
        assert_eq!(fetch(2, cast).unwrap_err().kind(), ErrorKind::Query);
        assert_eq!(fetch(3, cast).unwrap(), None);
    }
    // CAST already discarded the suffix before the domain decoder saw its input.
    assert_eq!(fetch(4, false).unwrap_err().kind(), ErrorKind::Query);
    assert_eq!(fetch(4, true).unwrap(), Some(Stage::Sent));
    block_on(db.close()).unwrap();
}
