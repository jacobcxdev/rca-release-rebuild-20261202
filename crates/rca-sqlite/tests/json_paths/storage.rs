//! Checks whole Serde models in SQLite TEXT columns and binary JSON in BLOB columns.

use std::{collections::BTreeMap, error::Error as _};

use diesel::{prelude::*, result::Error as DieselError};
use futures_executor::block_on;
use rca_sqlite::{
    Database, WriteError,
    json::{Decoded, Document, Path, to_jsonb},
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

diesel::table! {
    documents (id) {
        id -> Integer,
        plain -> Nullable<Text>,
        typed -> Nullable<Json>,
    }
}

fn fixture() -> (tempfile::TempDir, Connection, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("documents.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE documents(id INTEGER PRIMARY KEY, plain TEXT DEFAULT '17', typed TEXT DEFAULT '17')",
        )
        .unwrap();
    (dir, oracle, block_on(Database::open(path)).unwrap())
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Route {
    stops: Vec<(String, Option<u8>)>,
    label: String,
}

#[test]
fn binary_json_accepts_peer_encodings_and_binds_numeric_models_as_text() {
    use super::journeys::{id, packed, table};
    use serde_json::{Value, json};

    let (_dir, peer, db) = fixture();
    peer.execute_batch(
        r"CREATE TABLE journeys(id INTEGER PRIMARY KEY, body TEXT, packed BLOB);
           INSERT INTO journeys(id, packed) VALUES
             (1, jsonb('{count:0x2a,ratio:+.5,label:''\x41''}')),
             (2, jsonb('null')), (3, NULL);",
    )
    .unwrap();
    let rows = block_on(db.read_with(|conn| {
        Ok(table
            .order(id)
            .select(Document::<Option<Value>, _>::new(packed).at(Path::root()))
            .load::<Option<Decoded<Option<Value>>>>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        rows,
        [
            Some(Decoded(Some(
                json!({"count": 42, "ratio": 0.5, "label": "A"})
            ))),
            Some(Decoded(None)),
            None,
        ]
    );

    // The UTF-8 bytes of 3456 also form a valid JSONB encoding of 456.
    let inserted = block_on(db.write(|conn| {
        diesel::insert_into(table)
            .values((id.eq(4), packed.eq(to_jsonb(Decoded(3456)).nullable())))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(inserted, 1);
    let wire: (String, bool, String) = peer
        .query_row(
            "SELECT typeof(packed), json_valid(packed, 8), json(packed) FROM journeys WHERE id=4",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(wire, ("blob".into(), true, "3456".into()));
    block_on(db.close()).unwrap();
}

#[test]
fn stored_models_round_trip_and_distinguish_sql_null_from_json_null() {
    use documents::{id, plain, typed};

    type Cell = Option<Decoded<Option<Route>>>;

    let (_dir, oracle, db) = fixture();
    let model = Route {
        stops: vec![("雪".into(), Some(2)), ("Dock".into(), None)],
        label: r#"Pier "B""#.into(),
    };
    let model = block_on(db.write(move |conn| {
        diesel::insert_into(documents::table)
            .values((
                id.eq(1),
                plain.eq(Decoded(&model)),
                typed.eq(Decoded(&model)),
            ))
            .execute(conn)?;
        diesel::insert_into(documents::table)
            .values((
                id.eq(2),
                plain.eq(Decoded(None::<u8>)),
                typed.eq(Decoded(None::<u8>)),
            ))
            .execute(conn)?;
        diesel::insert_into(documents::table)
            .values((
                id.eq(3),
                plain.eq(None::<Decoded<Route>>),
                typed.eq(None::<Decoded<Route>>),
            ))
            .execute(conn)?;
        Ok::<_, DieselError>(model)
    }))
    .unwrap();
    let wire = r#"{"stops":[["雪",2],["Dock",null]],"label":"Pier \"B\""}"#;
    let matches: bool = oracle
        .query_row(
            "SELECT count(*) = 3 FROM documents WHERE
             (id = 1 AND typeof(plain) = 'text' AND typeof(typed) = 'text' AND plain = ?1 AND typed = ?1)
             OR (id = 2 AND plain = 'null' AND typed = 'null')
             OR (id = 3 AND plain IS NULL AND typed IS NULL)",
            [wire],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        matches,
        "both Diesel declarations must store ordinary JSON text"
    );

    let rows = block_on(db.read_with(|conn| {
        Ok(documents::table
            .order(id)
            .select((plain, typed))
            .load::<(Cell, Cell)>(conn)?)
    }))
    .unwrap();
    let expected = [Some(Decoded(Some(model))), Some(Decoded(None)), None];
    assert_eq!(rows.len(), expected.len());
    for ((plain_cell, typed_cell), expected) in rows.iter().zip(&expected) {
        assert_eq!(plain_cell, expected);
        assert_eq!(typed_cell, expected);
    }
    block_on(db.close()).unwrap();
}

#[test]
fn external_corruption_preserves_serde_errors_and_never_coerces_a_blob() {
    let (_dir, oracle, db) = fixture();
    oracle
        .execute_batch(
            r#"INSERT INTO documents VALUES(1, '!', '!'), (2, '"stop"', '"stop"'),
               (3, X'3432', X'3432'), (4, CAST(X'22FF22' AS TEXT), CAST(X'22FF22' AS TEXT));"#,
        )
        .unwrap();
    for plain in [true, false] {
        for (id, text) in [(1, Some("!")), (2, Some(r#""stop""#)), (3, None), (4, None)] {
            let error = block_on(db.read_with(move |conn| {
                let query = documents::table.find(id);
                let value = if plain {
                    query
                        .select(documents::plain)
                        .first::<Option<Decoded<u8>>>(conn)?
                } else {
                    query
                        .select(documents::typed)
                        .first::<Option<Decoded<u8>>>(conn)?
                };
                Ok(value)
            }))
            .unwrap_err();
            let Some(DieselError::DeserializationError(cause)) =
                error.source().and_then(|e| e.downcast_ref::<DieselError>())
            else {
                panic!("expected a decoding error for row {id}: {error:?}");
            };
            let cause = cause
                .downcast_ref::<diesel::result::DeserializeFieldError>()
                .map_or(cause.as_ref(), |field| field.error.as_ref());
            if let Some(text) = text {
                let actual = cause.downcast_ref::<serde_json::Error>().unwrap();
                let expected = serde_json::from_str::<u8>(text).unwrap_err();
                assert_eq!(actual.classify(), expected.classify());
                assert_eq!(
                    (actual.line(), actual.column()),
                    (expected.line(), expected.column())
                );
            } else if id == 3 {
                // The BLOB spells valid JSON (42). A text coercion would accept it.
                assert_eq!(cause.to_string(), "expected JSON stored as SQLite TEXT");
            } else {
                let utf8 = cause.downcast_ref::<std::str::Utf8Error>().unwrap();
                assert_eq!((utf8.valid_up_to(), utf8.error_len()), (1, Some(1)));
            }
        }
    }
    block_on(db.close()).unwrap();
}

#[test]
fn a_serde_bind_error_rolls_back_an_earlier_successful_statement() {
    let (_dir, oracle, db) = fixture();
    oracle
        .execute("INSERT INTO documents VALUES(1, '7', '7')", [])
        .unwrap();
    for plain in [true, false] {
        let result = block_on(db.write(move |conn| {
            let row = documents::table.find(1);
            assert_eq!(
                diesel::update(row)
                    .set(documents::plain.eq("8"))
                    .execute(conn)?,
                1
            );
            // An array cannot be a JSON object key.
            let invalid = Decoded(BTreeMap::from([([1_u8, 2], 3_u8)]));
            if plain {
                diesel::update(row)
                    .set(documents::plain.eq(invalid))
                    .execute(conn)
            } else {
                diesel::update(row)
                    .set(documents::typed.eq(invalid))
                    .execute(conn)
            }
        }));
        let Err(WriteError::Rejected(DieselError::SerializationError(error))) = result else {
            panic!("expected the original Serde bind error");
        };
        let actual = error.downcast_ref::<serde_json::Error>().unwrap();
        let expected = serde_json::to_string(&BTreeMap::from([([1_u8, 2], 3_u8)])).unwrap_err();
        assert_eq!(actual.to_string(), expected.to_string());
        let unchanged: bool = oracle
            .query_row(
                "SELECT plain = '7' AND typed = '7' FROM documents WHERE id=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(unchanged, "the first statement must also roll back");
    }
    block_on(db.close()).unwrap();
}
