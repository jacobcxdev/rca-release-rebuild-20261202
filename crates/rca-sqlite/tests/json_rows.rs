//! Reads correlated SQLite JSON row relations through ordinary Diesel views and aliases.

use diesel::{
    prelude::*,
    sql_types::{Binary, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::Database;
use rusqlite::{Connection, params};

diesel::table! {
    documents(id) {
        id -> Integer,
        words -> Nullable<Text>,
        attributes -> Nullable<Binary>,
    }
}

// SQLite's virtual-table functions also accept a join on their hidden input
// column. These are app-specific read-only projections, not universal types
// for JSON keys and values. CHECK constrains the root; each SELECT constrains
// the element kind before decoding its value.
diesel::view! {
    #[sql_name = "json_each"]
    words {
        json -> Nullable<Text>,
        key -> BigInt,
        value -> Text,
        #[sql_name = "type"]
        kind -> Text,
    }
}
diesel::view! {
    #[sql_name = "json_each"]
    text_members {
        json -> Nullable<Binary>,
        key -> Text,
        value -> Text,
        #[sql_name = "type"]
        kind -> Text,
    }
}
diesel::view! {
    #[sql_name = "jsonb_each"]
    binary_members {
        json -> Nullable<Binary>,
        key -> Text,
        value -> Binary,
        #[sql_name = "type"]
        kind -> Text,
    }
}
diesel::allow_tables_to_appear_in_same_query!(documents, words, text_members, binary_members);

#[diesel::declare_sql_function]
extern "SQL" {
    #[sql_name = "typeof"]
    fn storage(value: Binary) -> Text;
    #[sql_name = "json"]
    fn render(value: Binary) -> Text;
    #[sql_name = "json_extract"]
    fn member(value: Binary, path: Text) -> Nullable<Text>;
}

#[test]
fn two_array_aliases_only_pair_text_from_the_same_parent() {
    use documents as d;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("arrays.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch(
        "CREATE TABLE documents(id INTEGER PRIMARY KEY, words TEXT CHECK(json_type(words)='array'),
                                attributes BLOB);
         INSERT INTO documents(id,words) VALUES
             (1,'[\"blue\",\"red\",\"gray\"]'),(2,'[\"other\",42]'),(3,'[]'),(4,NULL);",
    ).unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let pairs = block_on(db.read_with(|conn| {
        let (a, b) = diesel::alias!(words as first_word, words as second_word);
        Ok(d::table
            .inner_join(a.on(a.field(words::json).eq(d::words)))
            .inner_join(b.on(b.field(words::json).eq(d::words)))
            .filter(
                a.field(words::kind)
                    .eq("text")
                    .and(b.field(words::kind).eq("text")),
            )
            .filter(a.field(words::key).lt(b.field(words::key)))
            .order((d::id, a.field(words::key), b.field(words::key)))
            .select((
                d::id,
                a.field(words::key),
                a.field(words::value),
                b.field(words::key),
                b.field(words::value),
            ))
            .load::<(i32, i64, String, i64, String)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        pairs,
        [
            (1, 0, "blue".to_owned(), 1, "red".to_owned()),
            (1, 0, "blue".to_owned(), 2, "gray".to_owned()),
            (1, 1, "red".to_owned(), 2, "gray".to_owned()),
        ]
    );
    // Keeping the predicate in ON preserves parents with no matching elements.
    let outer = block_on(db.read_with(|conn| {
        Ok(d::table
            .left_join(words::view.on(words::json.eq(d::words).and(words::kind.eq("text"))))
            .order((d::id, words::key.nullable()))
            .select((d::id, words::value.nullable()))
            .load::<(i32, Option<String>)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        outer,
        [
            (1, Some("blue".to_owned())),
            (1, Some("red".to_owned())),
            (1, Some("gray".to_owned())),
            (2, Some("other".to_owned())),
            (3, None),
            (4, None),
        ]
    );
    let elements = block_on(db.read_with(|conn| {
        Ok(d::table
            .inner_join(words::view.on(words::json.eq(d::words)))
            .filter(d::id.ge(3))
            .count()
            .get_result::<i64>(conn)?)
    }))
    .unwrap();
    assert_eq!(elements, 0, "neither [] nor SQL NULL has an element");
    block_on(db.close()).unwrap();
}

#[test]
fn dictionary_keys_are_bound_and_only_compound_jsonb_values_are_blobs() {
    use {binary_members as b, documents as d, text_members as t};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("members.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE documents(id INTEGER PRIMARY KEY, words TEXT,
             attributes BLOB CHECK(json_type(attributes)='object'));",
        )
        .unwrap();
    let key = "a.\"b\\c";
    let nested = r#"{"label":"right","child":[1,null]}"#;
    for (id, doc) in [
        (
            1,
            Some(
                r#"{"a.\"b\\c":{"label":"right","child":[1,null]},"list":[2],"nil":null,"count":9,"word":"red","yes":true}"#,
            ),
        ),
        (2, Some(r#"{"a.\"b\\c":{"other":"left"}}"#)),
        (3, Some("{}")),
        (4, None),
    ] {
        oracle
            .execute(
                "INSERT INTO documents(id,attributes) VALUES(?,jsonb(?))",
                params![id, doc],
            )
            .unwrap();
    }
    let db = block_on(Database::open(path)).unwrap();
    let (text, binary, classes) = block_on(db.read_with(move |conn| {
        let text = d::table
            .inner_join(t::view.on(t::json.eq(d::attributes)))
            .filter(t::kind.eq("object").and(t::key.eq(key)))
            .order(d::id)
            .select((d::id, t::value))
            .load::<(i32, String)>(conn)?;
        let binary = d::table
            .inner_join(b::view.on(b::json.eq(d::attributes)))
            .filter(b::kind.eq("object").and(b::key.eq(key)))
            .order(d::id)
            .select((
                d::id,
                b::value,
                render(b::value),
                member(b::value, "$.label"),
            ))
            .load::<(i32, Vec<u8>, String, Option<String>)>(conn)?;
        // typeof() inspects the native storage class; never decode an integer
        // or a string as Vec<u8> merely because it came from jsonb_each.
        let classes = d::table
            .inner_join(b::view.on(b::json.eq(d::attributes)))
            .filter(d::id.eq(1))
            .order(b::key)
            .select((b::key, b::kind, storage(b::value)))
            .load::<(String, String, String)>(conn)?;
        Ok((text, binary, classes))
    }))
    .unwrap();
    let expected_text = [
        (1, nested.to_owned()),
        (2, r#"{"other":"left"}"#.to_owned()),
    ];
    assert_eq!(text, expected_text);
    let expected: Vec<_> = expected_text
        .into_iter()
        .map(|(id, text)| {
            let bytes = oracle
                .query_row("SELECT jsonb(?)", [&text], |r| r.get::<_, Vec<u8>>(0))
                .unwrap();
            (id, bytes, text, (id == 1).then(|| "right".to_owned()))
        })
        .collect();
    assert_eq!(binary, expected);
    assert_eq!(
        classes,
        [
            (key, "object", "blob"),
            ("count", "integer", "integer"),
            ("list", "array", "blob"),
            ("nil", "null", "null"),
            ("word", "text", "text"),
            ("yes", "true", "integer"),
        ]
        .map(|(k, t, s)| (k.to_owned(), t.to_owned(), s.to_owned()))
    );
    block_on(db.close()).unwrap();
}
