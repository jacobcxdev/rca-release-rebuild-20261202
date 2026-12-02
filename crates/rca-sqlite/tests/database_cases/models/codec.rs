//! Writes a nullable application codec without confusing its sentinel with SQL NULL.

use std::error::Error as _;

use diesel::{
    deserialize::{self, FromSql, FromSqlRow},
    expression::AsExpression,
    prelude::*,
    query_builder::QueryId,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{SqlType, Text},
    sqlite::{Sqlite, SqliteType, SqliteValue},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ReadResult};
use rusqlite::Connection;

#[derive(Debug, SqlType, QueryId)]
#[diesel(sqlite_type(name = "Text"))]
pub struct FlagText;

// Only Diesel's schema needs the implicit rowid. The domain model has no key.
diesel::table! {
    use diesel::sql_types::{BigInt, Nullable, Text};
    use super::FlagText;
    alerts (rowid) {
        rowid -> BigInt,
        label -> Text,
        flag -> Nullable<FlagText>,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = FlagText)]
struct Flag(Option<bool>);

impl Default for Flag {
    fn default() -> Self {
        Self(Some(false))
    }
}

impl ToSql<FlagText, Sqlite> for Flag {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        out.set_value(match self.0 {
            None => "unset",
            Some(false) => "off",
            Some(true) => "on",
        });
        Ok(IsNull::No)
    }
}

impl FromSql<FlagText, Sqlite> for Flag {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("flag is not TEXT".into());
        }
        match <String as FromSql<Text, Sqlite>>::from_sql(bytes)?.as_str() {
            "unset" => Ok(Self(None)),
            "off" => Ok(Self(Some(false))),
            "on" => Ok(Self(Some(true))),
            _ => Err("invalid flag bytes".into()),
        }
    }
}

#[derive(Debug, Queryable, Selectable, rca_sqlite::Draft)]
#[diesel(table_name = alerts, check_for_backend(Sqlite))]
#[draft(name = AlertDraft, changeset)]
struct Alert {
    label: String,
    #[draft(default)]
    #[diesel(treat_none_as_default_value = true, treat_none_as_null = false)]
    flag: Option<Flag>,
}

fn fetch(db: &Database, label: &'static str) -> ReadResult<Alert> {
    block_on(db.read_with(move |conn| {
        Ok(alerts::table
            .filter(alerts::label.eq(label))
            .select(Alert::as_select())
            .first(conn)?)
    }))
}

fn stored(oracle: &Connection, label: &str, expected: Option<&[u8]>) {
    let (class, bytes): (String, Option<Vec<u8>>) = oracle
        .query_row(
            "SELECT typeof(flag), CAST(flag AS BLOB) FROM alerts WHERE label = ?",
            [label],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(class, if expected.is_some() { "text" } else { "null" });
    assert_eq!(bytes.as_deref(), expected);
}

#[test]
fn the_codec_preserves_domain_absence_separately_from_null_and_omission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alerts.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE alerts(label TEXT NOT NULL, flag TEXT DEFAULT 'on')")
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    block_on(db.write(|conn| {
        for (label, flag) in [
            ("omitted", None),
            ("null", Some(None)),
            ("sentinel", Some(Some(Flag(None)))),
            ("app", Some(Some(Flag::default()))),
        ] {
            diesel::insert_into(alerts::table)
                .values(AlertDraft {
                    label: label.into(),
                    flag,
                })
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();

    for (label, encoded, decoded) in [
        ("omitted", Some(b"on".as_slice()), Some(Flag(Some(true)))),
        ("null", None, None),
        ("sentinel", Some(b"unset".as_slice()), Some(Flag(None))),
        ("app", Some(b"off".as_slice()), Some(Flag(Some(false)))),
    ] {
        stored(&oracle, label, encoded);
        let row = fetch(&db, label).unwrap();
        assert_eq!(row.flag, decoded);
        assert_eq!(AlertDraft::from(row).flag, Some(decoded));
    }

    let mut keep = AlertDraft::from(fetch(&db, "app").unwrap());
    keep.flag = None;
    keep.label = "renamed".into();
    oracle
        .execute("UPDATE alerts SET flag='unset' WHERE label='app'", [])
        .unwrap();
    let mut clear = AlertDraft::from(fetch(&db, "omitted").unwrap());
    clear.flag = Some(None);
    block_on(db.write(move |conn| {
        for (label, draft) in [("app", keep), ("omitted", clear)] {
            diesel::update(alerts::table.filter(alerts::label.eq(label)))
                .set(draft)
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();
    stored(&oracle, "renamed", Some(b"unset"));
    stored(&oracle, "omitted", None);

    oracle
        .execute("INSERT INTO alerts VALUES('invalid','?')", [])
        .unwrap();
    stored(&oracle, "invalid", Some(b"?"));
    let error = fetch(&db, "invalid").unwrap_err();
    let cause = error
        .source()
        .and_then(|source| source.downcast_ref::<diesel::result::Error>());
    let Some(diesel::result::Error::DeserializationError(field)) = cause else {
        panic!("expected a field decoding error, got {cause:?}");
    };
    assert_eq!(field.source().unwrap().to_string(), "invalid flag bytes");
    block_on(db.close()).unwrap();
}

#[test]
fn utf16_flags_keep_the_application_sentinel_distinct_from_sql_null() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alerts.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "PRAGMA encoding='UTF-16le';
         CREATE TABLE alerts(label TEXT NOT NULL, flag TEXT);
         INSERT INTO alerts VALUES ('sentinel','unset'),('enabled','on'),('missing',NULL);",
        )
        .unwrap();
    stored(&oracle, "sentinel", Some(b"u\0n\0s\0e\0t\0"));
    let db = block_on(Database::open(path)).unwrap();
    assert_eq!(fetch(&db, "sentinel").unwrap().flag, Some(Flag(None)));
    assert_eq!(fetch(&db, "enabled").unwrap().flag, Some(Flag(Some(true))));
    assert_eq!(fetch(&db, "missing").unwrap().flag, None);
    block_on(db.close()).unwrap();
}
