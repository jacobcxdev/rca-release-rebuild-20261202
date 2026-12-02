//! Checks ranking and markup when a view forwards a cursor past a same-named index.

use diesel::{
    connection::SimpleConnection as _, expression::IntoSql as _, prelude::*, sql_types::Text,
};
use rca_sqlite::{fts, relational::cte};

diesel::table! {
    notes(rowid) {
        rowid -> BigInt,
        #[sql_name = "notes"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
        absent -> Text,
    }
}

diesel::view! {
    source_rows {
        rowid -> BigInt,
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
    }
}

diesel::table! {
    w(rowid) {
        rowid -> BigInt,
        #[sql_name = "w"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        title -> Text,
    }
}

#[test]
fn an_internal_sql_name_cannot_hide_a_physical_index() {
    let mut db = SqliteConnection::establish(":memory:").unwrap();
    db.batch_execute("CREATE VIRTUAL TABLE w USING fts5(title); INSERT INTO w VALUES ('fern')")
        .unwrap();
    let index = fts::index(w::cursor, w::rank);
    let rank = w::table
        .filter(index.matches(fts::Pattern::Phrase("fern")))
        .filter(index.weighted([fts::weight(w::title, 3.0)]))
        .select(w::rank)
        .get_result::<Option<f64>>(&mut db)
        .unwrap();
    assert!(rank.is_some_and(|rank| rank < 0.0));
}

/// The attachment and temporary index deliberately disagree on column order.
fn forwarded_database() -> SqliteConnection {
    let mut db = SqliteConnection::establish(":memory:").unwrap();
    db.batch_execute(
        "ATTACH ':memory:' AS `my``notes`;
         CREATE VIRTUAL TABLE `my``notes`.notes USING fts5(title, body);
         CREATE VIRTUAL TABLE temp.notes USING fts5(body, title);
         INSERT INTO `my``notes`.notes VALUES
           ('red moss','blue fern'),('red fern','blue moss'),
           ('pine','ash'),('oak','birch'),('ash','elm'),('yew','fir');
         CREATE TEMP VIEW source_rows AS
           SELECT rowid, notes AS cursor, rank, title FROM `my``notes`.notes;",
    )
    .unwrap();
    db
}

#[test]
fn a_forwarded_cursor_uses_its_own_database_for_column_positions() {
    let mut db = forwarded_database();
    let source = || {
        cte(
            notes::table,
            source_rows::view.select((
                source_rows::rowid,
                source_rows::cursor,
                source_rows::rank,
                source_rows::title,
                "not a real column".into_sql::<Text>(),
            )),
        )
    };
    let index = fts::index(notes::cursor, notes::rank);
    let error = index.in_schema("my\0notes").unwrap_err();
    assert!(matches!(error, diesel::result::Error::QueryBuilderError(_)));

    // With no origin, neither rank nor markup can identify the forwarded table.
    for term in ["fern", "unmatched"] {
        let hits = notes::table.filter(index.matches(fts::Pattern::Phrase(term)));
        let rank = source()
            .apply(
                hits.filter(index.weighted([fts::weight(notes::title, 4.0)]))
                    .select(notes::rowid),
            )
            .load::<i64>(&mut db)
            .expect_err("an ambiguous rank must not reorder the hits");
        let markup = source()
            .apply(hits.select(index.highlight(notes::title, "<", ">").unwrap()))
            .load::<Option<String>>(&mut db)
            .expect_err("an ambiguous highlight must not return text from another field");
        for error in [rank, markup] {
            assert!(
                matches!(&error, diesel::result::Error::DatabaseError(_, cause)
                if cause.message().contains("is not a function")),
                "{error}"
            );
        }
    }

    let index = index.in_schema("my`notes").unwrap();
    let search = |term| notes::table.filter(index.matches(fts::Pattern::Phrase(term)));

    let rows = source()
        .apply(
            search("fern")
                .filter(index.weighted([fts::weight(notes::title, 4.0)]))
                .order((notes::rank, notes::rowid))
                .select((
                    notes::rowid,
                    index.highlight(notes::title, "<", ">").unwrap(),
                    index.snippet(notes::title, "[", "]", "…", 3).unwrap(),
                )),
        )
        .load::<(i64, Option<String>, Option<String>)>(&mut db)
        .unwrap();
    assert_eq!(
        rows,
        [
            (2, Some("red <fern>".into()), Some("red [fern]".into())),
            (1, Some("red moss".into()), Some("red moss".into())),
        ]
    );

    // Aliasing the forwarded rows must not replace the attached database.
    let hits = diesel::alias!(notes as forwarded_hits);
    let label = fts::index(notes::cursor, notes::rank).aliased(&hits);
    for index in [index.aliased(&hits), label.in_schema("my`notes").unwrap()] {
        let result = source().apply(
            hits.filter(index.matches(fts::Pattern::Phrase("fern")))
                .filter(index.weighted([fts::weight(notes::title, 4.0)]))
                .order((hits.field(notes::rank), hits.field(notes::rowid)))
                .select((
                    hits.field(notes::rowid),
                    index.highlight(notes::title, "<", ">").unwrap(),
                    index.snippet(notes::title, "[", "]", "…", 3).unwrap(),
                )),
        );
        assert_eq!(
            result
                .load::<(i64, Option<String>, Option<String>)>(&mut db)
                .unwrap(),
            rows
        );
    }

    for term in ["fern", "unmatched"] {
        let error = source()
            .apply(search(term).select(index.highlight(notes::absent, "<", ">").unwrap()))
            .load::<Option<String>>(&mut db)
            .unwrap_err();
        assert!(
            matches!(&error, diesel::result::Error::DatabaseError(_, cause)
            if cause.message().contains("no such column") && cause.message().contains("absent")),
            "{error}"
        );
    }
}

diesel::table! {
    wide(rowid) {
        rowid -> BigInt,
        #[sql_name = "wide"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        a -> Text,
        b -> Text,
        c -> Text,
        d -> Text,
        e -> Text,
        f -> Text,
        g -> Text,
        h -> Text,
        i -> Text,
        j -> Text,
    }
}

#[test]
fn ten_weighted_columns_rank_the_first_and_last_fields() {
    use fts::weight;
    let mut db = SqliteConnection::establish(":memory:").unwrap();
    db.batch_execute(
        "CREATE VIRTUAL TABLE wide USING fts5(a,b,c,d,e,f,g,h,i,j);
         INSERT INTO wide(a,j) VALUES ('fern',''),('','fern');",
    )
    .unwrap();

    let index = fts::index(wide::cursor, wide::rank);
    for (first, last, expected) in [(1.0, 6.0, [2, 1]), (6.0, 1.0, [1, 2])] {
        let ranked = wide::table
            .filter(index.matches(fts::Pattern::Phrase("fern")))
            .filter(index.weighted([
                weight(wide::j, last),
                weight(wide::i, 1.0),
                weight(wide::h, 1.0),
                weight(wide::g, 1.0),
                weight(wide::f, 1.0),
                weight(wide::e, 1.0),
                weight(wide::d, 1.0),
                weight(wide::c, 1.0),
                weight(wide::b, 1.0),
                weight(wide::a, first),
            ]))
            .order((wide::rank, wide::rowid))
            .select(wide::rowid)
            .load::<i64>(&mut db)
            .unwrap();
        assert_eq!(ranked, expected);
    }
}
