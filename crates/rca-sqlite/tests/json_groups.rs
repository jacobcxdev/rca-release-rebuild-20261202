//! Compares ordered JSON projections with ordinary relational reads in the same snapshot.

use std::collections::BTreeMap;

use diesel::{
    dsl::{json_group_array, json_object_1, json_object_2, jsonb_group_array},
    prelude::*,
    sql_types::{Integer, Json, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ReadResult, json::JsonFields};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{Value, json};

diesel::table! { boards(id) { id -> Integer, label -> Text, } }
diesel::table! {
    cards(board, id) {
        board -> Integer,
        id -> Integer,
        priority -> Integer,
        caption -> Nullable<Text>,
        visible -> Bool,
    }
}
diesel::table! {
    tags(id) {
        id -> Integer,
        board -> Nullable<Integer>,
        label -> Text,
    }
}
diesel::allow_tables_to_appear_in_same_query!(boards, cards, tags);

#[derive(Debug, PartialEq, Eq, Deserialize, JsonFields)]
struct BoardKey {
    #[serde(rename = "boardID")]
    id: i32,
    #[serde(rename = "displayName")]
    label: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize, JsonFields)]
struct Detail {
    #[serde(rename = "displayText")]
    caption: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Deserialize, JsonFields)]
struct Card {
    #[serde(rename = "cardID")]
    id: i32,
    detail: Detail,
}

#[test]
fn generic_json_projections_bind_different_fields_to_one_cached_statement() {
    use diesel::{
        Connection as _,
        connection::InstrumentationEvent,
        dsl::{json, sql},
        expression_methods::AnyJsonExpressionMethods,
        query_builder::QueryFragment,
        sqlite::Sqlite,
    };
    use rca_sqlite::json::{Decoded, Document, Path, Selection};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn projected<C: AnyJsonExpressionMethods + Clone, V>(
        column: C,
        path: Path<BoardKey, V>,
    ) -> Selection<C, V> {
        Document::new(column).at(path)
    }

    let input = r#"{"boardID":7,"displayName":"inbox"}"#;
    let column = || json::<Text, _>(input);
    let id = diesel::select(projected(column(), BoardKey::JSON_ID.path()));
    let id_path = BoardKey::JSON_ID.path();
    let native = diesel::select(column().retrieve_as_object_sqlite(id_path.as_str()));
    assert_eq!(
        diesel::debug_query::<Sqlite, _>(&id).to_string(),
        diesel::debug_query::<Sqlite, _>(&native).to_string()
    );

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let cached = Arc::clone(&count);
    conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
        if matches!(event, InstrumentationEvent::CacheQuery { .. }) {
            cached.fetch_add(1, Ordering::Relaxed);
        }
    });
    assert_eq!(
        id.get_result::<Option<Decoded<i32>>>(&mut conn).unwrap(),
        Some(Decoded(7))
    );
    let name = diesel::select(projected(column(), BoardKey::JSON_LABEL.path()));
    assert_eq!(
        name.get_result::<Option<Decoded<String>>>(&mut conn)
            .unwrap(),
        Some(Decoded("inbox".into()))
    );
    assert_eq!(count.load(Ordering::Relaxed), 1);

    let dynamic = projected(sql::<Json>("'{}'"), BoardKey::JSON_ID.path());
    assert!(!dynamic.is_safe_to_cache_prepared(&Sqlite).unwrap());
}

fn card_groups(conn: &mut SqliteConnection) -> QueryResult<Vec<(Value, Value)>> {
    let key = json_object_2::<Text, Integer, Text, Text, _, _, _, _>(
        BoardKey::JSON_ID.key(),
        boards::id,
        BoardKey::JSON_LABEL.key(),
        boards::label,
    );
    let detail = json_object_1::<Text, Nullable<Text>, _, _>(
        Detail::JSON_CAPTION.key(),
        cards::caption.nullable(),
    );
    let card = json_object_2::<Text, Nullable<Integer>, Text, Json, _, _, _, _>(
        Card::JSON_ID.key(),
        cards::id.nullable(),
        Card::JSON_DETAIL.key(),
        detail,
    );
    boards::table
        .left_join(cards::table.on(cards::board.eq(boards::id)))
        .group_by(boards::id)
        .select((
            key,
            json_group_array(card)
                .aggregate_order((cards::priority.asc(), cards::id.desc()))
                .aggregate_filter(cards::id.is_not_null().and(cards::visible)),
        ))
        .order(boards::id)
        .load(conn)
}

fn tag_groups(conn: &mut SqliteConnection) -> QueryResult<Vec<(i32, Value, Value)>> {
    let tag = json_object_2::<Text, Nullable<Integer>, Text, Nullable<Text>, _, _, _, _>(
        "tagID",
        tags::id.nullable(),
        "label",
        tags::label.nullable(),
    );
    boards::table
        .left_join(tags::table.on(tags::board.eq(boards::id.nullable())))
        .group_by(boards::id)
        .select((
            boards::id,
            jsonb_group_array(tag)
                .aggregate_order(tags::id.desc())
                .aggregate_filter(tags::id.is_not_null()),
            json_group_array(tags::label.nullable())
                .aggregate_distinct()
                .aggregate_order(tags::label.asc())
                .aggregate_filter(tags::id.is_not_null()),
        ))
        .order(boards::id)
        .load(conn)
}

#[test]
fn grouped_json_keeps_each_parents_ordered_members_and_nested_field_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("boards.sqlite");
    Connection::open(&path).unwrap().execute_batch(
        "CREATE TABLE boards(id INTEGER PRIMARY KEY, label TEXT NOT NULL);
         CREATE TABLE cards(board INTEGER NOT NULL, id INTEGER NOT NULL, priority INTEGER NOT NULL,
             caption TEXT, visible BOOLEAN NOT NULL, PRIMARY KEY(board,id)) WITHOUT ROWID;
         CREATE TABLE tags(id INTEGER PRIMARY KEY, board INTEGER, label TEXT NOT NULL, rowid INTEGER);
         INSERT INTO boards VALUES (7,'empty'),(40,'two by three'),(80,'filtered'),(99,'other');
         INSERT INTO cards VALUES (40,21,5,NULL,1),(40,19,5,NULL,1),(80,15,0,'exclude',0),
             (99,12,9,'later',1),(99,11,1,'first',1);
         INSERT INTO tags(id,board,label) VALUES (73,40,'same'),(71,40,'same'),(72,40,'other'),
             (76,99,'same'),(90,NULL,'orphan');",
    ).unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    block_on(db.read_with(|conn| -> ReadResult<()> {
        // Group each association separately so neither can multiply the other's members.
        let cards_json = card_groups(conn)?;
        let tags_json = tag_groups(conn)?;
        // Read each table without joins or JSON and group its rows once by the foreign key.
        let parents = boards::table
            .order(boards::id)
            .load::<(i32, String)>(conn)?;
        let mut expected_cards = BTreeMap::<i32, Vec<Card>>::new();
        for (parent, id, caption) in cards::table
            .filter(cards::visible)
            .order((cards::priority.asc(), cards::id.desc()))
            .select((cards::board, cards::id, cards::caption))
            .load::<(i32, i32, Option<String>)>(conn)?
        {
            expected_cards.entry(parent).or_default().push(Card {
                id,
                detail: Detail { caption },
            });
        }
        let mut expected_tags = BTreeMap::<i32, Vec<Value>>::new();
        for (parent, id, label) in tags::table
            .order(tags::id.desc())
            .select((tags::board, tags::id, tags::label))
            .load::<(Option<i32>, i32, String)>(conn)?
        {
            if let Some(parent) = parent {
                expected_tags
                    .entry(parent)
                    .or_default()
                    .push(json!({"tagID": id, "label": label}));
            }
        }

        assert_eq!(cards_json.len(), parents.len());
        assert_eq!(tags_json.len(), parents.len());
        for (((id, label), (key, cards)), (tag_parent, tags, labels)) in
            parents.into_iter().zip(cards_json).zip(tags_json)
        {
            assert_eq!(tag_parent, id);
            assert_eq!(key, json!({"boardID": id, "displayName": label}));
            assert_eq!(
                serde_json::from_value::<BoardKey>(key).unwrap(),
                BoardKey { id, label }
            );
            let wanted = expected_cards.remove(&id).unwrap_or_default();
            if id == 40 {
                assert_eq!(
                    cards,
                    json!([
                        {"cardID":21,"detail":{"displayText":null}},
                        {"cardID":19,"detail":{"displayText":null}}
                    ])
                );
                assert_eq!(tags, json!([
                    {"tagID":73,"label":"same"},{"tagID":72,"label":"other"},{"tagID":71,"label":"same"}
                ]));
                assert_eq!(labels, json!(["other", "same"]));
            }
            assert_eq!(serde_json::from_value::<Vec<Card>>(cards).unwrap(), wanted);
            assert_eq!(
                tags,
                Value::Array(expected_tags.remove(&id).unwrap_or_default())
            );
            if id == 7 || id == 80 {
                assert_eq!(labels, json!([]));
            }
        }
        assert!(expected_cards.is_empty() && expected_tags.is_empty());
        Ok(())
    }))
    .unwrap();
    block_on(db.close()).unwrap();
}
