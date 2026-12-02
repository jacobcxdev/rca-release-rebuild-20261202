//! Checks application-owned soft-delete scopes and optional SQL transformations.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use diesel::{
    dsl::case_when,
    prelude::*,
    sql_types::{Nullable, Text},
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind};
use rusqlite::Connection;

diesel::table! {
    notes(id) {
        id -> Integer,
        parent_id -> Nullable<Integer>,
        title -> Text,
        archived_at -> Nullable<Integer>,
        metadata -> Nullable<Text>,
    }
}

#[diesel::dsl::auto_type]
fn visible() -> _ {
    notes::table.filter(notes::archived_at.is_null())
}

#[derive(Debug, PartialEq, Eq, HasQuery)]
#[diesel(table_name = notes, base_query = visible(), base_query_type = visible)]
struct Note {
    id: i32,
    title: String,
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn measured_document(input: Nullable<Text>) -> Text;
    #[sql_name = "json_extract"]
    fn json_label(input: Text, path: Text) -> Nullable<Text>;
}

fn notebook(dir: &tempfile::TempDir, seed: &str) -> (Connection, Database, Arc<AtomicUsize>) {
    let path = dir.path().join("notes.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE notes(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES notes(id),
                            title TEXT NOT NULL, archived_at INTEGER, metadata TEXT);",
        )
        .unwrap();
    oracle.execute_batch(seed).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let db = block_on(
        Database::builder(path)
            .configure_connections(move |conn| {
                let count = Arc::clone(&count);
                measured_document_utils::register_impl(conn, move |input: Option<String>| {
                    count.fetch_add(1, Ordering::Relaxed);
                    // NULL is deliberately not a harmless input to the later JSON operation.
                    input.unwrap_or_else(|| "[".to_owned())
                })
            })
            .open(),
    )
    .unwrap();
    (oracle, db, calls)
}

#[test]
fn named_scope_restricts_reads_and_edits_but_not_explicit_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let (oracle, db, _) = notebook(
        &dir,
        "INSERT INTO notes(id,parent_id,title) VALUES(1,NULL,'Archive'),(2,1,'Active'),(3,NULL,'Discard');",
    );
    let changes = block_on(db.write(|conn| {
        let archived = diesel::update(visible().filter(notes::id.eq(1)))
            .set(notes::archived_at.eq(Some(72)))
            .execute(conn)?;
        let hidden_update = diesel::update(visible().filter(notes::id.eq(1)))
            .set(notes::title.eq("wrong"))
            .execute(conn)?;
        let hidden_delete = diesel::delete(visible().filter(notes::id.eq(1))).execute(conn)?;
        let discard = diesel::delete(visible().filter(notes::id.eq(3))).execute(conn)?;
        let maintenance = diesel::update(notes::table.find(1))
            .set(notes::title.eq("Restored name"))
            .execute(conn)?;
        Ok::<_, diesel::result::Error>((
            archived,
            hidden_update,
            hidden_delete,
            discard,
            maintenance,
        ))
    }))
    .unwrap();
    assert_eq!(changes, (1, 0, 0, 1, 1));

    let (list, hidden, joined, sql) = block_on(db.read_with(|conn| {
        let list = Note::query().order(notes::id).load::<Note>(conn)?;
        let hidden = Note::query()
            .filter(notes::id.eq(1))
            .first::<Note>(conn)
            .optional()?;
        // Scope the listed note. Looking up its historical parent is explicitly unscoped.
        let parent = diesel::alias!(notes as parent);
        let query = visible()
            .left_join(parent.on(notes::parent_id.eq(parent.field(notes::id).nullable())))
            .select((notes::id, parent.field(notes::title).nullable()))
            .order(notes::id);
        let sql = diesel::debug_query::<Sqlite, _>(&query).to_string();
        Ok((
            list,
            hidden,
            query.load::<(i32, Option<String>)>(conn)?,
            sql,
        ))
    }))
    .unwrap();
    assert_eq!(
        list,
        [Note {
            id: 2,
            title: "Active".into()
        }]
    );
    assert_eq!(hidden, None);
    assert_eq!(joined, [(2, Some("Restored name".into()))]);
    assert_eq!(sql.matches("IS NULL").count(), 1);
    let stored = oracle
        .prepare("SELECT id,title,archived_at FROM notes ORDER BY id")
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get::<_, i32>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i32>>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        stored,
        [
            (1, "Restored name".into(), Some(72)),
            (2, "Active".into(), None)
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn optional_mapping_skips_absent_inputs_but_not_malformed_documents() {
    let dir = tempfile::tempdir().unwrap();
    let (_oracle, db, calls) = notebook(
        &dir,
        r#"
        INSERT INTO notes(id,parent_id,title,metadata) VALUES
          (1,NULL,'no document',NULL),(2,1,'present parent',NULL),
          (3,NULL,'missing label','{}'),(4,3,'present document',NULL),
          (5,NULL,'labelled','{"label":"stored"}'),(6,5,'labelled parent',NULL),
          (7,NULL,'invalid','oops'),(8,7,'invalid parent',NULL);
    "#,
    );
    let mapped = |key: i32| {
        block_on(db.read_with(move |conn| {
            let parent = diesel::alias!(notes as parent);
            let input = parent.field(notes::metadata).nullable();
            let mapped = case_when(
                input.is_not_null(),
                json_label(measured_document(input), "$.label"),
            );
            Ok(notes::table
                .left_join(parent.on(notes::parent_id.eq(parent.field(notes::id).nullable())))
                .filter(notes::id.eq(key))
                .select((parent.field(notes::id).nullable(), mapped))
                .first::<(Option<i32>, Option<String>)>(conn)
                .optional()?)
        }))
    };
    // Keep the missing outer row separate from an outer row with an unmatched parent.
    assert_eq!(mapped(99).unwrap(), None);
    assert_eq!(mapped(1).unwrap(), Some((None, None)));
    assert_eq!(mapped(2).unwrap(), Some((Some(1), None)));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(mapped(4).unwrap(), Some((Some(3), None)));
    assert_eq!(mapped(6).unwrap(), Some((Some(5), Some("stored".into()))));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(mapped(8).unwrap_err().kind(), ErrorKind::Query);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    let unguarded = block_on(db.read_with(|conn| {
        Ok(
            diesel::select(json_label(measured_document(None::<String>), "$.label"))
                .get_result::<Option<String>>(conn)?,
        )
    }));
    assert_eq!(unguarded.unwrap_err().kind(), ErrorKind::Query);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    block_on(db.close()).unwrap();
}

#[test]
fn conditional_fragments_keep_the_scope_grouping_binds_and_write_order() {
    let dir = tempfile::tempdir().unwrap();
    let (oracle, db, _) = notebook(
        &dir,
        "INSERT INTO notes(id,title,archived_at) VALUES
        (1,'one',NULL),(2,'two',NULL),(3,'three',NULL),(4,'four',NULL),
        (5,'five',NULL),(6,'six',NULL),(7,'hidden',72),(8,'eight',NULL);",
    );

    let page = |bounds: Option<(i32, i32)>, excluded: &'static [i32], limit: Option<i64>| {
        block_on(db.read_with(move |conn| {
            let mut query = visible()
                .select(notes::id)
                .order(notes::id)
                .into_boxed::<Sqlite>();
            if let Some((minimum, pinned)) = bounds {
                query = query.filter(notes::id.ge(minimum).or(notes::id.eq(pinned)));
            }
            for &id in excluded {
                query = query.filter(notes::id.ne(id));
            }
            if let Some(limit) = limit {
                query = query.limit(limit);
            }
            let rendered = diesel::debug_query::<Sqlite, _>(&query).to_string();
            Ok((query.load::<i32>(conn)?, rendered))
        }))
        .unwrap()
    };
    let (all, empty_filters) = page(None, &[], None);
    assert_eq!(all, [1, 2, 3, 4, 5, 6, 8]);
    assert_eq!(empty_filters.matches('?').count(), 0);
    let (selected, rendered) = page(Some((4, 1)), &[4, 6], Some(2));
    assert_eq!(selected, [1, 5]);
    let (shape, binds) = rendered.split_once(" -- binds: ").unwrap();
    assert_eq!(shape.matches('?').count(), 5);
    assert_eq!(binds, "[4, 1, 4, 6, 2]");
    // An OR for a pinned ID must not let a hidden note escape the base scope.
    assert_eq!(page(Some((8, 7)), &[], None).0, [8]);

    block_on(db.write(|conn| {
        let edits = [
            Some((1, "first")),
            None,
            Some((5, "other")),
            Some((1, "last")),
        ];
        for (id, title) in edits.into_iter().flatten() {
            diesel::update(visible().filter(notes::id.eq(id)))
                .set(notes::title.eq(title))
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();
    let stored = oracle
        .prepare("SELECT title FROM notes WHERE id IN (1,5,7) ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(stored, ["last", "other", "hidden"]);
    block_on(db.close()).unwrap();
}
