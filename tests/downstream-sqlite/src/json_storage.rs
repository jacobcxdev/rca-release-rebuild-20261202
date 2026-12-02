//! Stores an application model as JSON text or SQLite JSONB, without a custom binary codec.

mod dates;

use database::{
    Database,
    diesel::{
        self,
        connection::SimpleConnection,
        dsl::sql,
        prelude::*,
        result::Error::DeserializationError,
        sql_types::{Bool, Json, Nullable, Text},
    },
    json::{Decoded, Document, Path, to_jsonb},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

diesel::table! {
    json_documents (id) {
        id -> Integer,
        text_doc -> Nullable<Json>,
        binary_doc -> Nullable<Jsonb>,
    }
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Pantry {
    #[serde(rename = "displayName")]
    name: String,
    shelves: Vec<Option<Shelf>>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Shelf {
    count: u32,
}

pub(super) async fn exercise(
    db: &Database,
    path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    use json_documents::{binary_doc, id, table, text_doc};

    let pantry = Pantry {
        name: "Green \"Tea\"".into(),
        shelves: vec![None, Some(Shelf { count: 3 })],
    };
    let model = serde_json::to_value(&pantry)?;
    let cases = [
        Some(model),
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(json!([])),
    ];
    let inputs = cases.clone();
    let expected_pantry = db
        .write(move |conn| -> QueryResult<Pantry> {
            conn.batch_execute(
                "CREATE TABLE json_documents(id INTEGER PRIMARY KEY, text_doc TEXT, binary_doc BLOB)",
            )?;
            for (key, value) in (1_i32..).zip(inputs) {
                diesel::insert_into(table)
                    .values((
                        id.eq(key),
                        text_doc.eq(value.as_ref()),
                        binary_doc.eq(value.as_ref()),
                    ))
                    .execute(conn)?;
            }
            // Read a full model in the same statement that stores it as binary JSON.
            let stored = diesel::insert_into(table)
                .values((
                    id.eq(11),
                    binary_doc.eq(to_jsonb(Decoded(&pantry)).nullable()),
                ))
                .returning(Document::<Pantry, _>::new(binary_doc).at(Path::root()))
                .get_result::<Option<Decoded<Pantry>>>(conn)?;
            assert_eq!(stored.as_ref().map(|value| &value.0), Some(&pantry));
            conn.batch_execute(
                r#"INSERT INTO json_documents VALUES
                (6, NULL, jsonb('{"displayName":"Green \"Tea\"","shelves":[null,{"count":3}]}')),
                (7, NULL, jsonb('0x2a')),
                (8, 'not JSON', x'ff'),
                (9, NULL, x'1722'),
                (10, NULL, x'c700')"#,
            )?;
            Ok(pantry)
        })
        .await?;

    let rows = db
        .read_with(|conn| {
            Ok(table
                .filter(id.le(5))
                .order(id)
                .select((
                    text_doc,
                    binary_doc,
                    sql::<Text>("typeof(text_doc)"),
                    sql::<Text>("typeof(binary_doc)"),
                    sql::<Nullable<Json>>("json(binary_doc)"),
                ))
                .load::<(Option<Value>, Option<Value>, String, String, Option<Value>)>(conn)?)
        })
        .await?;
    assert_eq!(rows.len(), cases.len());
    for ((text, blob, text_class, blob_class, sqlite_decoded), expected) in
        rows.into_iter().zip(cases)
    {
        let classes = if expected.is_some() {
            ("text", "blob")
        } else {
            ("null", "null")
        };
        assert_eq!((text_class.as_str(), blob_class.as_str()), classes);
        assert_eq!(text, expected);
        assert_eq!(blob, expected);
        assert_eq!(sqlite_decoded, expected);
    }

    let native = db
        .read_with(|conn| {
            Ok(table
                .find(6)
                .select(binary_doc)
                .first::<Option<Value>>(conn)?)
        })
        .await?;
    let native = native.ok_or("SQLite unexpectedly produced a SQL NULL")?;
    assert_eq!(serde_json::from_value::<Pantry>(native)?, expected_pantry);

    let (valid_blob, scalar, bad_text, bad_blob) = db
        .read_with(|conn| {
            // SQLite reads its own JSON5 encoding. No second SELECT or raw decoder is needed.
            let (valid, scalar) = table
                .find(7)
                .select((
                    sql::<Bool>("json_valid(binary_doc, 8)"),
                    Document::<i32, _>::new(binary_doc).at(Path::root()),
                ))
                .first::<(bool, Option<Decoded<i32>>)>(conn)?;
            let text = table.find(8).select(text_doc).first::<Option<Value>>(conn);
            let blob = table
                .find(8)
                .select(binary_doc)
                .first::<Option<Value>>(conn);
            Ok((
                valid,
                scalar,
                matches!(text, Err(DeserializationError(_))),
                matches!(blob, Err(DeserializationError(_))),
            ))
        })
        .await?;
    assert!(valid_blob, "SQLite must recognise its own JSON5 integer");
    assert_eq!(scalar, Some(Decoded(42)));
    assert!(
        bad_text && bad_blob,
        "neither malformed value may become JSON null"
    );

    // Row 9 has a JSONB string with an unescaped quote in its plain-text payload.
    // Row 10 has a valid empty JSONB string with a longer size header than it needs.
    let validated = db
        .read_with(|conn| {
            Ok(table
                .filter(id.between(9, 10))
                .filter(sql::<Bool>("json_valid(binary_doc, 8)"))
                .select((id, binary_doc))
                .load::<(i32, Option<Value>)>(conn)?)
        })
        .await?;
    assert_eq!(validated, [(10, Some(json!("")))]);
    dates::exercise(db, path).await
}
