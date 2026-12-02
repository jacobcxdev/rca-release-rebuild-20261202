//! Uses explicit SQLite UUID encodings in a model, a SQL function, and JSON.

use diesel::{
    deserialize::{self, FromSql, FromSqlRow},
    expression::AsExpression,
    prelude::*,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{Binary, Nullable, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind};
use rusqlite::Connection;
use uuid::Uuid;

diesel::table! {
    identifiers (id) {
        id -> Integer,
        packed -> Nullable<Binary>,
        spelling -> Nullable<Text>,
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = Binary, sql_type = Text)]
struct Identifier(Uuid);

impl ToSql<Binary, Sqlite> for Identifier {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(self.0.as_bytes().as_slice());
        Ok(IsNull::No)
    }
}

impl FromSql<Binary, Sqlite> for Identifier {
    fn from_sql(mut bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Binary) {
            return Err("expected a UUID BLOB".into());
        }
        Ok(Self(Uuid::from_slice(bytes.read_blob())?))
    }
}

impl ToSql<Text, Sqlite> for Identifier {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(format!("{:X}", self.0));
        Ok(IsNull::No)
    }
}

impl FromSql<Text, Sqlite> for Identifier {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("expected UUID TEXT".into());
        }
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        if text.len() != uuid::fmt::Hyphenated::LENGTH {
            return Err("expected a hyphenated UUID".into());
        }
        Ok(Self(Uuid::try_parse_ascii(text.as_bytes())?))
    }
}

#[derive(Debug, PartialEq, Eq, Insertable, Queryable, Selectable)]
#[diesel(table_name = identifiers, treat_none_as_default_value = false)]
struct Record {
    id: i32,
    packed: Option<Identifier>,
    spelling: Option<Identifier>,
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn uuid_bytes(value: Nullable<Text>) -> Nullable<Binary>;
    fn uuid_text(value: Nullable<Binary>) -> Nullable<Text>;
}

fn open(encoding: &str) -> (tempfile::TempDir, Connection, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ids.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.pragma_update(None, "encoding", encoding).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE identifiers(id INTEGER PRIMARY KEY,
                                      packed BLOB DEFAULT X'FF', spelling TEXT DEFAULT 'not supplied')",
        )
        .unwrap();
    let installed: String = oracle
        .pragma_query_value(None, "encoding", |row| row.get(0))
        .unwrap();
    assert_eq!(installed, encoding);
    let db = block_on(
        Database::builder(path)
            .configure_connections(|conn| {
                uuid_bytes_utils::register_impl(conn, |id: Option<Identifier>| id)?;
                uuid_text_utils::register_impl(conn, |id: Option<Identifier>| id)
            })
            .open(),
    )
    .unwrap();
    (dir, oracle, db)
}

const DNS_TEXT: &str = "6BA7B810-9DAD-11D1-80B4-00C04FD430C8";
const DNS_BYTES: &[u8] = &[
    0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
];

#[test]
fn model_and_json_round_trip_the_installed_uuid_representations() {
    let (_dir, oracle, db) = open("UTF-8");
    let dns = Some(Identifier(Uuid::NAMESPACE_DNS));
    block_on(db.write(move |conn| {
        for (id, value) in [(1, dns), (2, None)] {
            diesel::insert_into(identifiers::table)
                .values(Record {
                    id,
                    packed: value,
                    spelling: value,
                })
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();
    let (blob_class, packed, text_class, ascii): (String, Vec<u8>, String, Vec<u8>) = oracle
        .query_row(
            "SELECT typeof(packed), packed, typeof(spelling), CAST(spelling AS BLOB)
             FROM identifiers WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        (blob_class.as_str(), packed.as_slice()),
        ("blob", DNS_BYTES)
    );
    assert_eq!(
        (text_class.as_str(), ascii.as_slice()),
        ("text", DNS_TEXT.as_bytes())
    );
    oracle
        .execute(
            "INSERT INTO identifiers VALUES (3, ?, ?)",
            (DNS_BYTES, "6ba7b810-9dad-11d1-80b4-00c04fd430c8"),
        )
        .unwrap();

    let (rows, bytes, json) = block_on(db.read_with(|conn| {
        use identifiers::{id, spelling, table};
        let rows = table
            .order(id)
            .select(Record::as_select())
            .load::<Record>(conn)?;
        let bytes = table
            .order(id)
            .select(uuid_bytes(spelling))
            .load::<Option<Vec<u8>>>(conn)?;
        let encoded = diesel::dsl::sql::<Text>(
            "json_object('blob', uuid_text(packed), 'text', uuid_text(uuid_bytes(spelling)))",
        );
        let json = table.order(id).select(encoded).load::<String>(conn)?;
        Ok((rows, bytes, json))
    }))
    .unwrap();
    assert_eq!(
        rows,
        [(1, dns), (2, None), (3, dns)].map(|(id, value)| Record {
            id,
            packed: value,
            spelling: value,
        })
    );
    assert_eq!(
        bytes,
        [Some(DNS_BYTES.to_vec()), None, Some(DNS_BYTES.to_vec())]
    );
    let expected = format!(r#"{{"blob":"{DNS_TEXT}","text":"{DNS_TEXT}"}}"#);
    assert_eq!(
        json,
        [expected.as_str(), r#"{"blob":null,"text":null}"#, &expected]
    );

    // Read independently authored JSON, rather than trusting a round trip
    // through one writer and its own decoder.
    let decoded = block_on(db.read_with(|conn| {
        let value = diesel::dsl::sql::<Nullable<Text>>("json_extract(")
            .bind::<Text, _>(r#"{"id":"6ba7b810-9dad-11d1-80b4-00c04fd430c8"}"#)
            .sql(", '$.id')");
        Ok(diesel::select(uuid_bytes(value)).get_result::<Option<Vec<u8>>>(conn)?)
    }))
    .unwrap();
    assert_eq!(decoded.as_deref(), Some(DNS_BYTES));
    block_on(db.close()).unwrap();
}

#[test]
fn nullable_row_and_function_reject_malformed_non_null_values() {
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        check_nullable_values(encoding);
    }
}

fn check_nullable_values(encoding: &str) {
    let (_dir, oracle, db) = open(encoding);
    oracle
        .execute_batch(
            "INSERT INTO identifiers VALUES
          (1, zeroblob(15), '6BA7B810-9DAD-11D1-80B4-00C04FD430CZ'),
          (2, zeroblob(17), '6BA7B8109DAD11D180B400C04FD430C8'),
          (3, '1234567890123456', CAST('6BA7B810-9DAD-11D1-80B4-00C04FD430C8' AS BLOB)),
          (4, NULL, NULL);",
        )
        .unwrap();
    oracle
        .execute(
            "INSERT INTO identifiers VALUES (5, ?, ?)",
            (DNS_BYTES, DNS_TEXT),
        )
        .unwrap();
    let (row, argument) = block_on(db.read_with(|conn| {
        Ok(identifiers::table
            .find(5)
            .select((identifiers::spelling, uuid_bytes(identifiers::spelling)))
            .first::<(Option<Identifier>, Option<Vec<u8>>)>(conn)?)
    }))
    .unwrap();
    assert_eq!(row, Some(Identifier(Uuid::NAMESPACE_DNS)), "{encoding}");
    assert_eq!(argument.as_deref(), Some(DNS_BYTES), "{encoding}");
    for id in 1..=4 {
        let binary_row = block_on(db.read_with(move |conn| {
            Ok(identifiers::table
                .find(id)
                .select(identifiers::packed)
                .first::<Option<Identifier>>(conn)?)
        }));
        let text_row = block_on(db.read_with(move |conn| {
            Ok(identifiers::table
                .find(id)
                .select(identifiers::spelling)
                .first::<Option<Identifier>>(conn)?)
        }));
        let argument = block_on(db.read_with(move |conn| {
            Ok(identifiers::table
                .find(id)
                .select(uuid_bytes(identifiers::spelling))
                .first::<Option<Vec<u8>>>(conn)?)
        }));
        if id == 4 {
            assert_eq!(binary_row.unwrap(), None);
            assert_eq!(text_row.unwrap(), None);
            assert_eq!(argument.unwrap(), None);
        } else {
            assert_eq!(binary_row.unwrap_err().kind(), ErrorKind::Query);
            assert_eq!(text_row.unwrap_err().kind(), ErrorKind::Query);
            assert_eq!(argument.unwrap_err().kind(), ErrorKind::Query);
        }
    }
    block_on(db.close()).unwrap();
}
