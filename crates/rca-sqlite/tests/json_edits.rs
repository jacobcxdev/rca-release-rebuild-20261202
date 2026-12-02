//! Compares typed SQLite JSON edits with the independently decoded committed document.

use diesel::{
    dsl,
    prelude::*,
    sql_types::{Integer, Json, Jsonb, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{
    Database, WriteError,
    json::{Document, JsonFields, Path, array_insert},
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

diesel::table! {
    docs(id) {
        id -> Integer,
        body -> Json,
        packed -> Jsonb,
    }
}

struct File {
    db: Database,
    oracle: Connection,
    _dir: tempfile::TempDir,
}

impl File {
    fn new(initial: &Value) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("edits.sqlite");
        let oracle = Connection::open(&path).unwrap();
        oracle
            .execute_batch(
                "CREATE TABLE docs(id INTEGER PRIMARY KEY, body ANY, packed ANY) STRICT;",
            )
            .unwrap();
        oracle
            .execute(
                "INSERT INTO docs VALUES(1,json(?1),jsonb(?1))",
                [initial.to_string()],
            )
            .unwrap();
        let db = block_on(Database::open(&path)).unwrap();
        Self {
            db,
            oracle,
            _dir: dir,
        }
    }

    fn check(&self, expected: &Value) {
        let (text_class, blob_class, plain, packed): (String, String, String, String) = self
            .oracle
            .query_row(
                "SELECT typeof(body),typeof(packed),body,json(packed) FROM docs WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(text_class, "text");
        assert_eq!(blob_class, "blob");
        assert_eq!(&serde_json::from_str::<Value>(&plain).unwrap(), expected);
        assert_eq!(&serde_json::from_str::<Value>(&packed).unwrap(), expected);
    }
}

// Run the two native representations in the same managed write and check
// their stored results from another connection, after the commit.
macro_rules! edit {
    ($file:expr, $text:expr, $blob:expr, $expected:expr) => {{
        let affected = block_on($file.db.write(move |conn| {
            diesel::update(docs::table.find(1))
                .set((docs::body.eq($text), docs::packed.eq($blob)))
                .execute(conn)
        }))
        .unwrap();
        assert_eq!(affected, 1);
        $file.check(&$expected);
    }};
}

#[test]
fn insert_replace_and_set_resolve_conflicts_from_left_to_right() {
    #[derive(Deserialize, Serialize, JsonFields)]
    struct Properties {
        required: i32,
        nullable: Option<bool>,
    }
    let file = File::new(&json!({"required": 1, "nullable": null}));
    edit!(
        file,
        dsl::json_insert_2::<Json, Text, Text, _, _, _, _, _>(
            docs::body,
            "$.new",
            "first",
            "$.new",
            "later"
        ),
        dsl::jsonb_insert_2::<Jsonb, Text, Text, _, _, _, _, _>(
            docs::packed,
            "$.new",
            "first",
            "$.new",
            "later"
        ),
        json!({"required": 1, "nullable": null, "new": "first"})
    );
    // A present JSON null is not a missing key; replace can change it.
    // json(...) marks the SQLite value as a JSON boolean, not the text "true".
    let nullable = Properties::JSON_NULLABLE.path();
    let yes = nullable.encode(&Some(true)).unwrap().to_string();
    edit!(
        file,
        dsl::json_replace_2::<Json, Json, Integer, _, _, _, _, _>(
            docs::body,
            nullable.as_str(),
            dsl::json::<Text, _>(&yes),
            "$.absent",
            8
        ),
        dsl::jsonb_replace_2::<Jsonb, Json, Integer, _, _, _, _, _>(
            docs::packed,
            nullable.as_str(),
            dsl::json::<Text, _>(&yes),
            "$.absent",
            8
        ),
        json!({"required": 1, "nullable": true, "new": "first"})
    );
    let required = Properties::JSON_REQUIRED.path();
    edit!(
        file,
        dsl::json_replace_2::<Json, Integer, Integer, _, _, _, _, _>(
            docs::body,
            required.as_str(),
            2,
            required.as_str(),
            3
        ),
        dsl::jsonb_replace_2::<Jsonb, Integer, Integer, _, _, _, _, _>(
            docs::packed,
            required.as_str(),
            2,
            required.as_str(),
            3
        ),
        json!({"required": 3, "nullable": true, "new": "first"})
    );
    // The left uses a variadic call and the right uses nested calls. Both
    // must change the same new key twice and preserve the final SQL text.
    edit!(
        file,
        dsl::json_set_2::<Json, Json, Text, _, _, _, _, _>(
            docs::body,
            "$.literal",
            dsl::json::<Text, _>("false"),
            "$.literal",
            "false"
        ),
        dsl::jsonb_set_1::<Jsonb, Text, _, _, _>(
            dsl::jsonb_set_1::<Jsonb, Json, _, _, _>(
                docs::packed,
                "$.literal",
                dsl::json::<Text, _>("false")
            ),
            "$.literal",
            "false"
        ),
        json!({"required": 3, "nullable": true, "new": "first", "literal": "false"})
    );
    edit!(
        file,
        dsl::json_set_1::<Json, Nullable<Text>, _, _, _>(docs::body, "$.nullable", None::<String>),
        dsl::jsonb_set_1::<Jsonb, Nullable<Text>, _, _, _>(
            docs::packed,
            "$.nullable",
            None::<String>
        ),
        json!({"required": 3, "nullable": null, "new": "first", "literal": "false"})
    );
    block_on(file.db.close()).unwrap();
}

#[derive(Deserialize, Serialize, JsonFields)]
struct List {
    #[serde(rename = "work-items")]
    items: Vec<String>,
}

#[test]
fn insertion_shifts_the_index_append_preserves_it_and_removals_see_each_other() {
    let file = File::new(&json!({"work-items":["tea", "water", "lime"]}));
    let ice = String::from("ice");
    edit!(
        file,
        Document::<List, _>::new(docs::body)
            .insert_at(List::JSON_ITEMS.path(), 1, &ice)
            .unwrap(),
        Document::<List, _>::new(docs::packed)
            .insert_at_binary(List::JSON_ITEMS.path(), 1, &ice)
            .unwrap(),
        json!({"work-items":["tea", "ice", "water", "lime"]})
    );
    let outside = String::from("out of range");
    edit!(
        file,
        Document::<List, _>::new(docs::body)
            .insert_at(List::JSON_ITEMS.path(), 19, &outside)
            .unwrap(),
        Document::<List, _>::new(docs::packed)
            .insert_at_binary(List::JSON_ITEMS.path(), 19, &outside)
            .unwrap(),
        json!({"work-items":["tea", "ice", "water", "lime"]})
    );
    let failure = block_on(file.db.write(|conn| {
        diesel::update(docs::table.find(1))
            .set(docs::body.eq(array_insert(
                docs::body,
                List::JSON_ITEMS.path().as_str(),
                json!("no index"),
            )))
            .execute(conn)
    }));
    assert!(matches!(
        failure,
        Err(WriteError::Rejected(diesel::result::Error::DatabaseError(
            _,
            _
        )))
    ));
    file.check(&json!({"work-items":["tea", "ice", "water", "lime"]}));
    edit!(
        file,
        dsl::json_insert_1::<Json, Text, _, _, _>(docs::body, "$.\"work-items\"[#]", "mint"),
        dsl::jsonb_insert_1::<Jsonb, Text, _, _, _>(docs::packed, "$.\"work-items\"[#]", "mint"),
        json!({"work-items":["tea", "ice", "water", "lime", "mint"]})
    );
    let first = List::JSON_ITEMS.path().index(0);
    // Removing the same position twice consumes two different elements.
    // A root path can disappear entirely, so Diesel types removal as nullable.
    edit!(
        file,
        dsl::json_remove_2::<Json, _, _, _>(docs::body, first.as_str(), first.as_str())
            .assume_not_null(),
        dsl::jsonb_remove_1::<Nullable<Jsonb>, _, _>(
            dsl::jsonb_remove_1::<Jsonb, _, _>(docs::packed, first.as_str()),
            first.as_str()
        )
        .assume_not_null(),
        json!({"work-items":["water", "lime", "mint"]})
    );
    block_on(file.db.close()).unwrap();
}

#[test]
fn a_typed_array_insert_encodes_json_null_and_rejects_an_unrepresentable_element() {
    type Flags = Vec<Option<bool>>;
    type Entries = Vec<std::collections::BTreeMap<(i32, i32), bool>>;

    let file = File::new(&json!([true]));
    edit!(
        file,
        Document::<Flags, _>::new(docs::body)
            .insert_at(Path::root(), 1, &None)
            .unwrap(),
        Document::<Flags, _>::new(docs::packed)
            .insert_at_binary(Path::root(), 1, &None)
            .unwrap(),
        json!([true, null])
    );

    let invalid = std::collections::BTreeMap::from([((1, 2), true)]);
    let text = Document::<Entries, _>::new(docs::body)
        .insert_at(Path::root(), 0, &invalid)
        .unwrap_err();
    let binary = Document::<Entries, _>::new(docs::packed)
        .insert_at_binary(Path::root(), 0, &invalid)
        .unwrap_err();
    let cause = serde_json::to_value(&invalid).unwrap_err().to_string();
    assert_eq!(text.to_string(), cause);
    assert_eq!(binary.to_string(), cause);
    block_on(file.db.close()).unwrap();
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Queued {
        reason: String,
    },
    Done {
        #[serde(rename = "total-ms")]
        elapsed: i32,
    },
}

#[derive(Deserialize, Serialize, JsonFields)]
struct Task {
    state: Status,
    title: String,
}

#[test]
fn replacing_a_case_and_merge_patch_are_different_operations() {
    let file =
        File::new(&json!({"state":{"queued":{"reason":"new"}}, "title":"keep", "events":[1,2,3]}));
    let state = Task::JSON_STATE.path();
    let done = state
        .encode(&Status::Done { elapsed: 17 })
        .unwrap()
        .to_string();
    let changed = json!({"state":{"done":{"total-ms":17}}, "title":"keep", "events":[1,2,3]});
    edit!(
        file,
        dsl::json_set_1::<Json, Json, _, _, _>(
            docs::body,
            state.as_str(),
            dsl::json::<Text, _>(&done)
        ),
        dsl::jsonb_set_1::<Jsonb, Json, _, _, _>(
            docs::packed,
            state.as_str(),
            dsl::json::<Text, _>(&done)
        ),
        changed
    );
    edit!(
        file,
        dsl::json_replace_1::<Json, Text, _, _, _>(docs::body, "$.state.queued.reason", "stale"),
        dsl::jsonb_replace_1::<Jsonb, Text, _, _, _>(
            docs::packed,
            "$.state.queued.reason",
            "stale"
        ),
        changed
    );
    let stored: String = file
        .oracle
        .query_row("SELECT json(packed) FROM docs", [], |row| row.get(0))
        .unwrap();
    let task: Task = serde_json::from_str(&stored).unwrap();
    assert_eq!(task.state, Status::Done { elapsed: 17 });
    assert_eq!(task.title, "keep");

    // RFC 7396 merges nested objects, removes a key for a patch-null, and
    // replaces a whole array.
    // Assigning the same object at a path instead would discard total-ms.
    let patch = r#"{"state":{"done":{"checked":true}},"title":null,"events":[4,5]}"#;
    edit!(
        file,
        dsl::json_patch::<Json, Json, _, _>(docs::body, dsl::json::<Text, _>(patch)),
        dsl::jsonb_patch::<Jsonb, Json, _, _>(docs::packed, dsl::json::<Text, _>(patch)),
        json!({"state":{"done":{"total-ms":17,"checked":true}}, "events":[4,5]})
    );
    block_on(file.db.close()).unwrap();
}
