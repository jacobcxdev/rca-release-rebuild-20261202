//! Selects typed fields from the same application documents in TEXT and BLOB columns.

#![expect(
    uncommon_codepoints,
    reason = "the Unicode naming test uses two IPA letters with newly assigned capitals"
)]
#![expect(
    clippy::disallowed_script_idents,
    reason = "this crate tests a collision between Greek identifiers after normalisation"
)]

use std::num::NonZeroUsize;

use diesel::{
    connection::SimpleConnection,
    dsl::json_array_length_with_path,
    prelude::*,
    result::Error::DeserializationError,
    sql_types::{Integer, Json, Jsonb, Nullable, Text},
};
use rca_sqlite::json::{Decoded, Document, JsonFields, Member, Path};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[path = "json_paths/storage.rs"]
mod storage;

diesel::table! {
    journeys(id) {
        id -> Integer,
        body -> Nullable<Json>,
        packed -> Nullable<Jsonb>,
    }
}

#[derive(JsonFields, Serialize)]
struct Journey {
    #[serde(rename = "route.\"\\stop")]
    route: Option<Route>,
    action: Action,
    memo: Option<String>,
}

#[derive(JsonFields, Serialize)]
struct Route {
    stops: Option<Vec<Stop>>,
}

#[derive(JsonFields, Serialize)]
struct Stop {
    code: String,
}

#[derive(Debug, Deserialize, Eq, JsonFields, PartialEq, Serialize)]
enum Action {
    #[serde(rename = "drop.off")]
    Deliver(Delivery),
    Hold(String),
    Idle,
}

#[derive(Debug, Deserialize, Eq, JsonFields, PartialEq, Serialize)]
struct Delivery {
    quantity: u16,
}

fn stops() -> Path<Journey, Option<Vec<Stop>>> {
    Journey::JSON_ROUTE
        .path()
        .present()
        .field(Route::JSON_STOPS)
}

#[test]
fn saved_projection_can_be_cloned_without_cloning_its_model_or_field() {
    // Neither Journey nor Route implements Clone. Only the field selection is copied.
    #[derive(Clone)]
    struct Projection {
        route: Member<Journey, Option<Route>>,
    }

    let projection = Projection {
        route: Journey::JSON_ROUTE,
    };
    let saved = projection.clone();
    let doc = Document::<Journey, _>::new(journeys::body);
    let first_stop = |projection: Projection| {
        projection
            .route
            .path()
            .present()
            .field(Route::JSON_STOPS)
            .present()
            .index(0)
            .field(Stop::JSON_CODE)
    };
    let pair = journeys::table
        .find(1)
        .select((doc.at(first_stop(projection)), doc.at(first_stop(saved))))
        .first::<(Option<Decoded<String>>, Option<Decoded<String>>)>(&mut fixture())
        .unwrap();
    assert_eq!(pair, (Some(Decoded("A".into())), Some(Decoded("A".into()))));
}

fn fixture() -> SqliteConnection {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE TABLE journeys(id INTEGER PRIMARY KEY, body TEXT, packed BLOB)")
        .unwrap();
    let journey = Journey {
        route: Some(Route {
            stops: Some(
                ["A", "B", "C"]
                    .map(|code| Stop { code: code.into() })
                    .into(),
            ),
        }),
        action: Action::Deliver(Delivery { quantity: 6 }),
        memo: None,
    };
    let inputs = [
        Some(serde_json::to_string(&journey).unwrap()),
        Some(json!({"action":{"Hold":"icy"}}).to_string()),
        None,
        Some(json!({"action":{"drop.off":{"quantity":"six"}}}).to_string()),
        Some(json!({"route.\"\\stop":null,"memo":"keep"}).to_string()),
    ];
    for (id, document) in (1_i32..).zip(inputs) {
        diesel::sql_query("INSERT INTO journeys VALUES(?1,json(?2),jsonb(?2))")
            .bind::<Integer, _>(id)
            .bind::<Nullable<Text>, _>(document)
            .execute(&mut conn)
            .unwrap();
    }
    conn
}

#[test]
fn model_members_indices_and_lengths_work_on_both_representations() {
    let conn = &mut fixture();
    macro_rules! check {
        ($column:expr, $sql_type:ty) => {{
            let doc = Document::<Journey, _>::new($column);
            let length_path = stops();
            let (first, last, outside, length) = journeys::table
                .find(1)
                .select((
                    doc.at(stops().present().index(0).field(Stop::JSON_CODE)),
                    doc.at(stops()
                        .present()
                        .index_from_end(NonZeroUsize::MIN)
                        .field(Stop::JSON_CODE)),
                    doc.at(stops().present().index(3).field(Stop::JSON_CODE)),
                    json_array_length_with_path::<$sql_type, _, _>($column, length_path.as_str()),
                ))
                .first::<(
                    Option<Decoded<String>>,
                    Option<Decoded<String>>,
                    Option<Decoded<String>>,
                    Option<i32>,
                )>(conn)
                .unwrap();
            assert_eq!(
                (first, last, outside, length),
                (
                    Some(Decoded("A".into())),
                    Some(Decoded("C".into())),
                    None,
                    Some(3)
                )
            );

            let absent_parents = journeys::table
                .filter(journeys::id.eq_any([2, 5]))
                .order(journeys::id)
                .select(doc.at(stops().present().index(0).field(Stop::JSON_CODE)))
                .load::<Option<Decoded<String>>>(conn)
                .unwrap();
            assert_eq!(absent_parents, [None, None]);
        }};
    }
    check!(journeys::body, Nullable<Json>);
    check!(journeys::packed, Nullable<Jsonb>);
}

#[test]
fn missing_members_inactive_cases_and_stored_type_errors_stay_distinct() {
    let conn = &mut fixture();
    macro_rules! check {
        ($column:expr) => {{
            let doc = Document::<Journey, _>::new($column);
            let memos = journeys::table
                .order(journeys::id)
                .select(($column.is_null(), doc.at(Journey::JSON_MEMO.path())))
                .load::<(bool, Option<Decoded<Option<String>>>)>(conn)
                .unwrap();
            assert_eq!(
                memos,
                [
                    (false, Some(Decoded(None))), // Present JSON null.
                    (false, None),                // Missing key in an existing document.
                    (true, None),                 // SQL NULL document.
                    (false, None),
                    (false, Some(Decoded(Some("keep".into())))),
                ]
            );

            let quantity = || {
                Journey::JSON_ACTION
                    .path()
                    .field(Action::JSON_DELIVER)
                    .field(Delivery::JSON_QUANTITY)
            };
            let held = Journey::JSON_ACTION.path().field(Action::JSON_HOLD);
            let cases = journeys::table
                .filter(journeys::id.le(2))
                .order(journeys::id)
                .select((doc.at(quantity()), doc.at(held)))
                .load::<(Option<Decoded<u16>>, Option<Decoded<String>>)>(conn)
                .unwrap();
            assert_eq!(
                cases,
                [
                    (Some(Decoded(6)), None),
                    (None, Some(Decoded("icy".into())))
                ]
            );
            let wrong_type = journeys::table
                .find(4)
                .select(doc.at(quantity()))
                .first::<Option<Decoded<u16>>>(conn);
            assert!(matches!(wrong_type, Err(DeserializationError(_))));
        }};
    }
    check!(journeys::body);
    check!(journeys::packed);
}

#[test]
fn manual_members_reject_invalid_utf8_in_text_and_binary_documents() {
    let conn = &mut fixture();
    // SQLite accepts invalid UTF-8 inside a quoted string and preserves its bytes.
    conn.batch_execute(
        "INSERT INTO journeys VALUES(6, CAST(X'7B226D656D6F223A22FF227D' AS TEXT),
         jsonb(CAST(X'7B226D656D6F223A22FF227D' AS TEXT)))",
    )
    .unwrap();
    let memo = Member::<Journey, Option<String>>::new("memo");

    macro_rules! check {
        ($column:ident) => {{
            let doc = Document::<Journey, _>::new(journeys::$column);
            let read = |id, conn: &mut SqliteConnection| {
                journeys::table
                    .find(id)
                    .select(doc.at(memo.path()))
                    .first::<Option<Decoded<Option<String>>>>(conn)
            };
            assert_eq!(
                read(5_i32, conn).unwrap(),
                Some(Decoded(Some("keep".into())))
            );
            let Err(DeserializationError(cause)) = read(6_i32, conn) else {
                panic!("expected an invalid UTF-8 row");
            };
            let field = cause
                .downcast_ref::<diesel::result::DeserializeFieldError>()
                .expect("Diesel must identify the selected field");
            assert!(
                field
                    .field_name
                    .as_deref()
                    .unwrap()
                    .contains(stringify!($column))
            );
            let utf8 = field.error.downcast_ref::<std::str::Utf8Error>().unwrap();
            assert_eq!((utf8.valid_up_to(), utf8.error_len()), (1, Some(1)));
        }};
    }
    check!(body);
    check!(packed);
}

#[test]
fn a_document_expression_preserves_the_callers_bind_error() {
    use diesel::{
        expression::AsExpression,
        result::Error::SerializationError,
        serialize::{self, IsNull, Output, ToSql},
        sqlite::Sqlite,
    };

    #[derive(Clone, Copy, Debug, AsExpression)]
    #[diesel(sql_type = Text)]
    struct Input<'a>(&'a [u8]);

    impl ToSql<Text, Sqlite> for Input<'_> {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
            out.set_value(std::str::from_utf8(self.0)?);
            Ok(IsNull::No)
        }
    }

    let conn = &mut fixture();
    let mut read = |bytes: &[u8]| {
        let doc = Document::<Journey, _>::new(diesel::dsl::json::<Text, _>(Input(bytes)));
        diesel::select(doc.at(Journey::JSON_MEMO.path()))
            .get_result::<Option<Decoded<Option<String>>>>(conn)
    };
    assert_eq!(
        read(br#"{"memo":"valid"}"#).unwrap(),
        Some(Decoded(Some("valid".into())))
    );
    let Err(SerializationError(cause)) = read(b"{\"memo\":\"\xff\"}") else {
        panic!("expected an invalid UTF-8 input");
    };
    assert!(cause.is::<std::str::Utf8Error>(), "{cause}");
}

#[test]
fn a_unit_variant_decodes_without_exposing_another_variants_payload() {
    let conn = &mut fixture();
    let action = serde_json::to_string(&json!({"action": Action::Idle})).unwrap();
    assert_eq!(action, r#"{"action":"Idle"}"#);
    let doc = Document::<Journey, _>::new(diesel::dsl::json::<Text, _>(&action));
    let read = diesel::select((
        doc.at(Journey::JSON_ACTION.path()),
        doc.at(Journey::JSON_ACTION.path().field(Action::JSON_HOLD)),
    ))
    .get_result::<(Option<Decoded<Action>>, Option<Decoded<String>>)>(conn)
    .unwrap();
    assert_eq!(read, (Some(Decoded(Action::Idle)), None));
}

#[test]
fn raw_keywords_digits_and_underscores_keep_their_public_json_names() {
    #[derive(JsonFields, Serialize)]
    struct Import {
        #[serde(rename = "kind")]
        r#type: String,
        _123: u32,
        __: bool,
    }

    assert_eq!(Import::JSON_TYPE.key(), "kind");
    assert_eq!(Import::JSON_123.key(), "_123");
    assert_eq!(Import::JSON_.key(), "__");
    let record = Import {
        r#type: "task".into(),
        _123: 7,
        __: false,
    };
    assert_eq!(
        serde_json::to_value(record).unwrap(),
        json!({"kind": "task", "_123": 7, "__": false})
    );
}

#[test]
fn unicode_names_keep_their_wire_keys_when_uppercase_is_not_a_rust_identifier() {
    #[derive(JsonFields, Serialize)]
    struct Reading {
        #[serde(rename = "transcription")]
        ɷ: Sound,
        café: u8,
    }
    #[derive(JsonFields, Serialize)]
    enum Sound {
        #[serde(rename = "tone")]
        Pitchɼ(u8),
    }

    let value = serde_json::to_string(&Reading {
        ɷ: Sound::Pitchɼ(7),
        café: 11,
    })
    .unwrap();
    assert_eq!(value, r#"{"transcription":{"tone":7},"café":11}"#);
    let doc = Document::<Reading, _>::new(diesel::dsl::json::<Text, _>(&value));
    let member = Reading::JSON_ɷ.path().field(Sound::JSON_Pitchɼ);
    let actual = diesel::select((doc.at(member), doc.at(Reading::JSON_CAFÉ.path())))
        .get_result::<(Option<Decoded<u8>>, Option<Decoded<u8>>)>(&mut fixture())
        .unwrap();
    assert_eq!(actual, (Some(Decoded(7)), Some(Decoded(11))));
}

#[test]
fn storage_and_business_ids_keep_distinct_typed_json_paths() {
    #[derive(JsonFields, Serialize)]
    struct Import {
        _id: String,
        id: u32,
    }
    #[derive(JsonFields, Serialize)]
    #[expect(non_snake_case, reason = "the schema distinguishes ID from id")]
    struct Extended {
        id: u32,
        _id: String,
        ID: bool,
        label: String,
    }

    let wire = serde_json::to_string(&Import {
        _id: String::from("upstream-7"),
        id: 23,
    })
    .unwrap();
    let doc = Document::<Import, _>::new(diesel::dsl::json::<Text, _>(&wire));
    let result = diesel::select((
        doc.at(Import::JSON__id.path()),
        doc.at(Import::JSON_id.path()),
    ))
    .get_result::<(Option<Decoded<String>>, Option<Decoded<u32>>)>(&mut fixture())
    .unwrap();
    assert_eq!(
        result,
        (Some(Decoded(String::from("upstream-7"))), Some(Decoded(23)))
    );

    assert_eq!(Extended::JSON_id.key(), Import::JSON_id.key());
    assert_eq!(Extended::JSON__id.key(), Import::JSON__id.key());
    assert_eq!(Extended::JSON_ID.key(), "ID");
    assert_eq!(Extended::JSON_LABEL.key(), "label");
}

#[test]
fn a_fallback_name_cannot_take_another_members_typed_path() {
    // Uppercasing the first field gives the second field's spelling after Unicode
    // normalisation. The second and third fields both request the third spelling.
    #[derive(JsonFields, Serialize)]
    #[expect(non_snake_case, reason = "the Greek schema has case-sensitive keys")]
    struct Accents {
        ΐ: u32,
        Ϊ́: String,
        Ϊ: bool,
    }
    #[derive(JsonFields, Serialize)]
    #[expect(
        non_snake_case,
        reason = "the original two-member schema has case-sensitive keys"
    )]
    struct Original {
        ΐ: u32,
        Ϊ́: String,
    }

    let wire = serde_json::to_string(&Accents {
        ΐ: 7,
        Ϊ́: String::from("accent"),
        Ϊ: true,
    })
    .unwrap();
    let doc = Document::<Accents, _>::new(diesel::dsl::json::<Text, _>(&wire));
    let result = diesel::select((
        doc.at(Accents::JSON_ΐ.path()),
        doc.at(Accents::JSON_Ϊ́.path()),
        doc.at(Accents::JSON_Ϊ.path()),
    ))
    .get_result::<(
        Option<Decoded<u32>>,
        Option<Decoded<String>>,
        Option<Decoded<bool>>,
    )>(&mut fixture())
    .unwrap();
    assert_eq!(
        result,
        (
            Some(Decoded(7)),
            Some(Decoded(String::from("accent"))),
            Some(Decoded(true))
        )
    );

    assert_eq!(Original::JSON_Ϊ́.key(), "ΐ");
    assert_eq!(Original::JSON_Ϊ.key(), "Ϊ́");
}
