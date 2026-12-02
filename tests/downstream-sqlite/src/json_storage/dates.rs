//! Exchanges the application's established date and key spellings with a second file owner.

use std::{error::Error, path::Path};

use database::{
    Database,
    diesel::{
        self,
        connection::SimpleConnection,
        dsl::sql,
        prelude::*,
        sql_types::{Binary, Double, Nullable, Text},
    },
    json::{Decoded, Document, JsonFields},
};
use serde::{Deserialize, Serialize};

diesel::table! {
    history(id) {
        id -> Integer,
        last_modified -> Text,
        snapshot -> Json,
    }
}

// A Rust field rename must change neither the physical column nor the wire key.
#[derive(
    Debug, Deserialize, Insertable, JsonFields, PartialEq, Queryable, Selectable, Serialize,
)]
#[diesel(table_name = history)]
struct Mark {
    #[diesel(column_name = last_modified)]
    #[serde(rename = "updatedAt")]
    changed: String,
}

// An application can ask SQLite to convert the same UTC date text as the
// peer. Only the whole-second and three-digit fractional forms belong here.
fn read_instant(conn: &mut SqliteConnection, stamp: &str) -> QueryResult<f64> {
    diesel::select(
        sql::<Nullable<Double>>(
            "(SELECT CASE WHEN v IN (strftime('%Y-%m-%d %H:%M:%S',v),
                                     strftime('%Y-%m-%d %H:%M:%f',v))
                          THEN unixepoch(v,'subsec') END FROM (SELECT ",
        )
        .bind::<Text, _>(stamp)
        .sql(" AS v))"),
    )
    .get_result::<Option<f64>>(conn)?
    .ok_or_else(|| diesel::result::Error::DeserializationError("invalid shared timestamp".into()))
}

pub(super) async fn exercise(db: &Database, path: &Path) -> Result<(), Box<dyn Error>> {
    let mut peer = SqliteConnection::establish(path.to_str().ok_or("expected a UTF-8 path")?)?;
    // The first document reproduces the key and timestamp in the upstream
    // JSONBTests.swift snapshot. Whitespace and object key order are not a contract.
    peer.batch_execute(
        r#"CREATE TABLE history(id INTEGER PRIMARY KEY, last_modified TEXT NOT NULL,
            snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(snapshot)));
           INSERT INTO history VALUES
            (1,'SQL column sentinel','{ "updatedAt" : "1970-01-01 00:00:00.000" }'),
            (2,'SQL column sentinel','{"updatedAt":"1970-01-02 00:00:00"}'),
            (3,'SQL column sentinel','{"updatedAt":"not a date"}');"#,
    )?;

    let rows = db
        .read_with(|conn| {
            let document = Document::<Mark, _>::new(history::snapshot);
            let rows = history::table
                .order(history::id)
                .select((
                    Mark::as_select(),
                    history::snapshot,
                    document.at(Mark::JSON_CHANGED.path()),
                ))
                .load::<(Mark, Decoded<Mark>, Option<Decoded<String>>)>(conn)?;
            let mut instants = Vec::new();
            for (column, Decoded(decoded), selected) in rows {
                assert_eq!(column.changed, "SQL column sentinel");
                assert_eq!(selected, Some(Decoded(decoded.changed.clone())));
                match read_instant(conn, &decoded.changed) {
                    Ok(instant) => instants.push(Ok(instant)),
                    Err(diesel::result::Error::DeserializationError(_)) => instants.push(Err(())),
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(instants)
        })
        .await?;
    assert_eq!(rows, [Ok(0.0), Ok(86_400.0), Err(())]);

    // Format a nonzero, pre-epoch fractional instant, not text copied from the peer.
    let id = db
        .write(|conn| -> QueryResult<i32> {
            let changed = diesel::select(
                sql::<Text>("strftime('%Y-%m-%d %H:%M:%f',")
                    .bind::<Double, _>(-0.125)
                    .sql(",'unixepoch')"),
            )
            .get_result(conn)?;
            let mark = Mark { changed };
            let id = diesel::insert_into(history::table)
                .values(&mark)
                .returning(history::id)
                .get_result::<i32>(conn)?;
            diesel::update(history::table.find(id))
                .set(history::snapshot.eq(Decoded(&mark)))
                .execute(conn)?;
            Ok(id)
        })
        .await?;

    // Read literal physical names and bytes without serde or the generated member.
    let (column, class, object, missing): (String, String, Vec<u8>, bool) = history::table.find(id)
        .select((
            sql::<Text>("last_modified"),
            sql::<Text>("typeof(snapshot)"),
            sql::<Binary>("CAST(snapshot AS BLOB)"),
            sql::<diesel::sql_types::Bool>(
                "json_type(snapshot,'$.last_modified') IS NULL AND json_type(snapshot,'$.changed') IS NULL",
            ),
        ))
        .first(&mut peer)?;
    assert_eq!(column, "1969-12-31 23:59:59.875");
    assert_eq!(class, "text");
    assert_eq!(
        object.as_slice(),
        br#"{"updatedAt":"1969-12-31 23:59:59.875"}"#
    );
    assert!(missing);
    assert_eq!(read_instant(&mut peer, &column)?, -0.125);
    Ok(())
}
