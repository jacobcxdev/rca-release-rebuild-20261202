//! Checks typed FTS queries against bound independent SQL on the same installed file.

#[path = "fts_queries/forwarded.rs"]
mod forwarded;
#[path = "fts_queries/shadowed_metadata.rs"]
mod shadowed_metadata;

use diesel::{Connection as _, prelude::*};
use futures_executor::block_on;
use rca_sqlite::{
    Database, ErrorKind, ReadResult,
    fts::{self, Pattern},
};
use rusqlite::{Connection, params};

diesel::table! {
    #[sql_name = "note search"]
    notes (rowid) {
        rowid -> BigInt,
        #[sql_name = "note search"]
        cursor -> BigInt,
        #[sql_name = "note search\0suffix"]
        invalid_cursor -> BigInt,
        rank -> Nullable<Double>,
        #[sql_name = "first line"]
        title -> Text,
        body -> Nullable<Text>,
        absent -> Text,
    }
}

diesel::table! { pins(id) { id -> BigInt, } }
diesel::allow_tables_to_appear_in_same_query!(notes, pins);

diesel::table! {
    #[sql_name = "postings"]
    documents(rowid) {
        rowid -> BigInt,
        #[sql_name = "postings"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
        id -> Text,
        #[sql_name = "OiD"]
        object_id -> Text,
        #[sql_name = "_RoWiD_"]
        legacy_id -> Text,
        #[sql_name = "RoWiD"]
        rowid_text -> Text,
        #[sql_name = "RaNk"]
        rank_text -> Text,
        #[sql_name = "PoStInGs"]
        cursor_text -> Text,
    }
}
diesel::allow_tables_to_appear_in_same_query!(documents, pins);

diesel::table! { pragma_table_info(id) { id -> BigInt, } }
diesel::allow_tables_to_appear_in_same_query!(documents, pragma_table_info);

#[test]
fn highlighting_one_column_does_not_require_permission_to_read_its_neighbour() {
    use diesel::connection::SimpleConnection as _;
    use diesel::sqlite::{AuthorizerContext, AuthorizerDecision};

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        "CREATE VIRTUAL TABLE \"note search\" USING fts5(\"first line\", body);
         INSERT INTO \"note search\" VALUES ('fern leaf', 'garden');",
    )
    .unwrap();
    conn.on_authorize(|action| match action {
        AuthorizerContext::Read(read)
            if read.table == Some("note search") && read.column == Some("body") =>
        {
            AuthorizerDecision::Deny
        }
        _ => AuthorizerDecision::Allow,
    });

    let index = fts::index(notes::cursor, notes::rank);
    let hits = notes::table.filter(index.matches(Pattern::Phrase("fern")));
    let title = hits
        .select(index.highlight(notes::title, "<", ">").unwrap())
        .get_result::<Option<String>>(&mut conn)
        .unwrap();
    assert_eq!(title.as_deref(), Some("<fern> leaf"));

    let body = hits
        .select(index.highlight(notes::body, "<", ">").unwrap())
        .load::<Option<String>>(&mut conn);
    assert!(matches!(
        body,
        Err(diesel::result::Error::DatabaseError(..))
    ));
}

fn install(conn: &Connection, reversed: bool) {
    conn.execute_batch(if reversed {
        "DROP TABLE \"note search\";
         CREATE VIRTUAL TABLE \"note search\" USING fts5(body, \"first line\");"
    } else {
        "CREATE TABLE pins(id INTEGER PRIMARY KEY);
         INSERT INTO pins VALUES(17),(999);
         CREATE VIRTUAL TABLE \"note search\" USING fts5(\"first line\",body);"
    })
    .unwrap();
    for (id, title, body) in [
        (31, "a b fern d e", "a b needle d e"),
        (17, "a b needle d e", "a b fern d e"),
        (2, "fern OR \"moss\"", "phrase"),
        (4, "fern", "loose"),
        (8, "fresh fern OR moss today", "longer"),
        (12, "only moss", "loose"),
    ] {
        conn.execute(
            "INSERT INTO \"note search\"(rowid, \"first line\", body) VALUES (?,?,?)",
            params![id, title, body],
        )
        .unwrap();
    }
}

type Hit = (i64, Option<f64>, Option<String>, Option<String>);

#[test]
fn a_cte_can_share_the_name_of_the_fts_schema_lookup() {
    use diesel::connection::SimpleConnection as _;
    use rca_sqlite::relational::cte;

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        "CREATE TABLE pins(id INTEGER PRIMARY KEY);
         INSERT INTO pins VALUES(7);
         CREATE VIRTUAL TABLE main.postings USING fts5(title, body);
         CREATE VIRTUAL TABLE temp.postings USING fts5(body, title);
         INSERT INTO temp.postings(rowid, body, title) VALUES(7,'unused','red fern');",
    )
    .unwrap();

    let selected = cte(pragma_table_info::table, pins::table.select((pins::id,)));
    let index = fts::index(documents::cursor, documents::rank);
    let hits = documents::table
        .inner_join(pragma_table_info::table.on(pragma_table_info::id.eq(documents::rowid)))
        .filter(index.matches(Pattern::Phrase("fern")))
        .filter(index.weighted([fts::weight(documents::title, 4.0)]))
        .select((
            index.highlight(documents::title, "<", ">").unwrap(),
            index.snippet(documents::title, "[", "]", "…", 3).unwrap(),
        ));
    let (highlight, snippet) = selected
        .apply(hits)
        .get_result::<(Option<String>, Option<String>)>(&mut conn)
        .unwrap();
    assert_eq!(highlight.as_deref(), Some("red <fern>"));
    assert_eq!(snippet.as_deref(), Some("red [fern]"));
}

#[test]
fn an_outer_alias_cannot_supply_a_missing_search_column() {
    use diesel::connection::SimpleConnection as _;

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        "CREATE VIRTUAL TABLE postings USING fts5(title);
         INSERT INTO postings(rowid,title) VALUES(1,'fern');
         CREATE TABLE pins(id INTEGER PRIMARY KEY);
         INSERT INTO pins VALUES(1);",
    )
    .unwrap();

    // The outer table has postings.id. The installed FTS table does not.
    let (hits, pins_as_postings) = diesel::alias!(documents as hits, pins as postings);
    let index = fts::index(documents::cursor, documents::rank).aliased(&hits);
    let search = |term| {
        hits.inner_join(
            pins_as_postings.on(pins_as_postings
                .field(pins::id)
                .eq(hits.field(documents::rowid))),
        )
        .filter(index.matches(Pattern::Phrase(term)))
    };
    let title = search("fern")
        .select(index.highlight(documents::title, "<", ">").unwrap())
        .get_result::<Option<String>>(&mut conn)
        .unwrap();
    assert_eq!(title.as_deref(), Some("<fern>"));

    for term in ["fern", "no match"] {
        let highlight = search(term)
            .select(index.highlight(documents::id, "<", ">").unwrap())
            .load::<Option<String>>(&mut conn);
        let snippet = search(term)
            .select(index.snippet(documents::id, "<", ">", "…", 3).unwrap())
            .load::<Option<String>>(&mut conn);

        for result in [highlight, snippet] {
            assert!(
                matches!(result, Err(diesel::result::Error::DatabaseError(..))),
                "{result:?}"
            );
        }
    }
}

#[test]
fn auxiliary_functions_distinguish_content_from_hidden_names() {
    use diesel::connection::SimpleConnection as _;

    fn markup(
        conn: &mut SqliteConnection,
        term: &str,
        column: impl diesel::Column<Table = documents::table, SqlType = diesel::sql_types::Text> + Copy,
    ) -> [diesel::QueryResult<Vec<Option<String>>>; 2] {
        let index = fts::index(documents::cursor, documents::rank);
        let hits = documents::table.filter(index.matches(Pattern::Phrase(term)));
        [
            index
                .highlight(column, "<", ">")
                .and_then(|expr| hits.select(expr).load(conn)),
            index
                .snippet(column, "<", ">", "…", 8)
                .and_then(|expr| hits.select(expr).load(conn)),
        ]
    }

    for visible in [false, true] {
        let mut conn = SqliteConnection::establish(":memory:").unwrap();
        conn.batch_execute(if visible {
            "CREATE VIRTUAL TABLE postings USING fts5(title,oid,_rowid_);
             INSERT INTO postings VALUES('title needle','object needle','legacy needle');"
        } else {
            "CREATE VIRTUAL TABLE postings USING fts5(title);
             INSERT INTO postings VALUES('title needle');"
        })
        .unwrap();
        for term in ["needle", "absent"] {
            for (results, content) in [
                (
                    markup(&mut conn, term, documents::title),
                    Some("title <needle>"),
                ),
                (
                    markup(&mut conn, term, documents::object_id),
                    visible.then_some("object <needle>"),
                ),
                (
                    markup(&mut conn, term, documents::legacy_id),
                    visible.then_some("legacy <needle>"),
                ),
                (markup(&mut conn, term, documents::rowid_text), None),
                (markup(&mut conn, term, documents::rank_text), None),
                (markup(&mut conn, term, documents::cursor_text), None),
            ] {
                for result in results {
                    match content {
                        None => {
                            result.unwrap_err();
                        }
                        Some(_) if term == "absent" => {
                            assert_eq!(result.unwrap(), Vec::<Option<String>>::new());
                        }
                        Some(text) => assert_eq!(result.unwrap(), [Some(text.to_owned())]),
                    }
                }
            }
        }
    }
}

#[test]
fn weighted_search_rejects_a_cursor_name_with_a_valid_table_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index.sqlite");
    install(&Connection::open(&path).unwrap(), false);
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    let index = fts::index(notes::invalid_cursor, notes::rank);

    let query = notes::table
        .filter(fts::matches(notes::title, Pattern::Phrase("needle")))
        .filter(index.weighted([fts::weight(notes::title, 4.0)]))
        .select(notes::rowid);
    let debug = diesel::debug_query::<diesel::sqlite::Sqlite, _>(&query).to_string();
    let (_, binds) = debug.split_once("-- binds: ").unwrap();
    assert!(binds.contains(r#""note search\0suffix""#), "{debug}");
    assert!(!debug.contains("needle"));
    let result = query.load::<i64>(&mut conn);
    assert!(
        matches!(result, Err(diesel::result::Error::SerializationError(ref cause))
            if cause.to_string() == "FTS5 cursor names cannot contain NUL"),
        "{result:?}"
    );
}

fn ranked(conn: &mut SqliteConnection, title: f64, body: f64) -> ReadResult<Vec<Hit>> {
    let alias = diesel::alias!(notes as hits);
    let index = fts::index(notes::cursor, notes::rank).aliased(&alias);
    Ok(alias
        .filter(index.matches(Pattern::Phrase("needle")))
        .filter(index.weighted([
            fts::weight(notes::title, title),
            fts::weight(notes::body, body),
        ]))
        .order((alias.field(notes::rank), alias.field(notes::rowid)))
        .select((
            alias.field(notes::rowid),
            alias.field(notes::rank),
            index.highlight(notes::title, "<", ">")?,
            index.snippet(notes::body, "[", "]", "…", 3)?,
        ))
        .load(conn)?)
}

#[test]
fn scores_reverse_and_markup_follows_named_columns_after_reordering() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index.sqlite");
    let oracle = Connection::open(&path).unwrap();
    install(&oracle, false);
    let db = block_on(Database::builder(&path).require_fts5(true).open()).unwrap();
    for reversed in [false, true] {
        if reversed {
            install(&oracle, true);
        }
        for (title, body, ids) in [
            (4.25, 1.0, [17, 31]),
            (1.0, 4.25, [31, 17]),
            (1.0, 1.0, [17, 31]),
        ] {
            let (first, second, title_pos, body_pos) = if reversed {
                (body, title, 1, 0)
            } else {
                (title, body, 0, 1)
            };
            let expected: Vec<Hit> = oracle.prepare(
                "SELECT rowid, bm25(\"note search\", ?, ?) AS score,
                  highlight(\"note search\", ?, '<', '>'), snippet(\"note search\", ?, '[', ']', '…', 3)
                 FROM \"note search\" WHERE \"note search\" MATCH ? ORDER BY score,rowid"
            ).unwrap().query_map(params![first, second, title_pos, body_pos, "\"needle\""], |row|
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            ).unwrap().collect::<rusqlite::Result<_>>().unwrap();
            let actual = block_on(db.read_with(move |conn| ranked(conn, title, body))).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(actual.iter().map(|r| r.0).collect::<Vec<_>>(), ids);
            for (id, _, marked, excerpt) in actual {
                let (full, short) = if id == 17 {
                    ("a b <needle> d e", "a b fern…")
                } else {
                    ("a b fern d e", "a b [needle]…")
                };
                assert_eq!(marked.as_deref(), Some(full));
                assert_eq!(excerpt.as_deref(), Some(short));
            }
        }
    }
    block_on(db.close()).unwrap();
}

#[test]
fn phrases_grammar_column_filters_and_relational_equality_are_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("phrases.sqlite");
    let oracle = Connection::open(&path).unwrap();
    install(&oracle, false);
    let db = block_on(Database::open(&path)).unwrap();
    let index = fts::index(notes::cursor, notes::rank);
    let search = |pattern: Pattern<'static>| {
        block_on(db.read_with(move |conn| {
            Ok(notes::table
                .filter(index.matches(pattern))
                .select(notes::rowid)
                .order(notes::rowid)
                .load::<i64>(conn)?)
        }))
    };
    let text = "fern OR \"moss\"";
    assert_eq!(search(Pattern::Phrase(text)).unwrap(), [2, 8]);
    assert_eq!(
        search(Pattern::Expression(text)).unwrap(),
        [2, 4, 8, 12, 17, 31]
    );
    assert_eq!(search(Pattern::Phrase("needle")).unwrap(), [17, 31]);
    for input in [
        Pattern::Expression("needle OR"),
        Pattern::Phrase("needle\0OR"),
        Pattern::Expression("needle\0OR"),
    ] {
        assert_eq!(search(input).unwrap_err().kind(), ErrorKind::Query);
    }
    assert_eq!(search(Pattern::Phrase("")).unwrap(), Vec::<i64>::new());
    let (column, aliased_column, exact, optional) = block_on(db.read_with(move |conn| {
        let column = notes::table
            .filter(fts::matches(notes::title, Pattern::Phrase("needle")))
            .select(notes::rowid)
            .load::<i64>(conn)?;
        let exact = notes::table
            .filter(notes::title.eq(text))
            .select(notes::rowid)
            .load::<i64>(conn)?;
        let a = diesel::alias!(notes as optional_notes);
        let aliased = index.aliased(&a);
        let aliased_column = a
            .filter(fts::matches(
                a.field(notes::body),
                Pattern::Phrase("needle"),
            ))
            .select(a.field(notes::rowid))
            .load::<i64>(conn)?;
        let rows = pins::table
            .left_join(
                a.on(a
                    .field(notes::rowid)
                    .eq(pins::id)
                    .and(aliased.matches(Pattern::Phrase("needle")))),
            )
            .order(pins::id)
            .select((
                pins::id,
                a.field(notes::rowid).nullable(),
                aliased.highlight(notes::title, "<", ">")?.nullable(),
                aliased.snippet(notes::body, "[", "]", "…", 3)?.nullable(),
            ))
            .load::<(i64, Option<i64>, Option<String>, Option<String>)>(conn)?;
        let no_search_rank = notes::table
            .select(notes::rank)
            .first::<Option<f64>>(conn)?;
        assert_eq!(no_search_rank, None);
        Ok((column, aliased_column, exact, rows))
    }))
    .unwrap();
    assert_eq!(column, [17]);
    assert_eq!(aliased_column, [31]);
    assert_eq!(exact, [2]);
    assert_eq!(
        optional,
        [
            (
                17,
                Some(17),
                Some("a b <needle> d e".to_owned()),
                Some("a b fern…".to_owned())
            ),
            (999, None, None, None)
        ]
    );
    assert!(!format!("{:?}", Pattern::Phrase(text)).contains(text));
    assert!(!format!("{:?}", Pattern::Expression(text)).contains(text));
    block_on(db.close()).unwrap();
}

#[test]
fn invalid_columns_weights_and_token_limits_cannot_silently_select_column_zero() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("invalid.sqlite");
    install(&Connection::open(&path).unwrap(), false);
    let db = block_on(Database::open(&path)).unwrap();
    let idx = fts::index(notes::cursor, notes::rank);
    for weights in [
        [
            fts::weight(notes::absent, 4.0),
            fts::weight(notes::body, 1.0),
        ],
        [
            fts::weight(notes::title, 1.0),
            fts::weight(notes::title, 2.0),
        ],
        [
            fts::weight(notes::title, f64::NAN),
            fts::weight(notes::body, 1.0),
        ],
        [
            fts::weight(notes::title, -0.5),
            fts::weight(notes::body, 1.0),
        ],
    ] {
        let err = block_on(db.read_with(move |conn| {
            Ok(notes::table
                .filter(idx.matches(Pattern::Phrase("needle")))
                .filter(idx.weighted(weights))
                .select(notes::rank)
                .load::<Option<f64>>(conn)?)
        }))
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Query);
    }
    for error in [
        idx.snippet(notes::title, "[", "]", "…", 0).unwrap_err(),
        idx.snippet(notes::title, "[", "]", "…", 65).unwrap_err(),
        idx.highlight(notes::title, "a\0b", ">").unwrap_err(),
        idx.highlight(notes::title, "<", "a\0b").unwrap_err(),
        idx.snippet(notes::title, "[", "]", "a\0b", 3).unwrap_err(),
    ] {
        assert!(matches!(error, diesel::result::Error::QueryBuilderError(_)));
    }
    let err = block_on(db.read_with(move |conn| {
        Ok(notes::table
            .filter(idx.matches(Pattern::Phrase("needle")))
            .select(idx.highlight(notes::absent, "<", ">")?)
            .load::<Option<String>>(conn)?)
    }))
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Query);
    let tied = block_on(db.read_with(move |conn| {
        Ok(notes::table
            .filter(idx.matches(Pattern::Phrase("needle")))
            .filter(idx.weighted([]))
            .order((notes::rank, notes::rowid))
            .select(notes::rowid)
            .load::<i64>(conn)?)
    }))
    .unwrap();
    assert_eq!(tied, [17, 31]);
    block_on(db.close()).unwrap();
}
