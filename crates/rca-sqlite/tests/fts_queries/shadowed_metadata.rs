//! Searches a pre-existing index whose name hides SQLite's metadata function.

use diesel::{
    prelude::*,
    sql_query,
    sql_types::{Double, Integer, Text},
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadResult, fts::Pattern};
use rusqlite::Connection;

#[derive(QueryableByName)]
struct Column {
    #[diesel(sql_type = Integer)]
    cid: i32,
    #[diesel(sql_type = Text)]
    name: String,
}

#[derive(Debug, PartialEq, QueryableByName)]
struct Hit {
    #[diesel(sql_type = Text)]
    marked: String,
    #[diesel(sql_type = Text)]
    excerpt: String,
}

/// Reads the two-column layout from SQLite itself, not the shadowed table function.
fn title_position(conn: &mut SqliteConnection) -> QueryResult<i32> {
    let columns = sql_query("PRAGMA main.table_info('pragma_table_info')").load::<Column>(conn)?;
    columns
        .iter()
        .find(|c| c.name == "title")
        .map(|c| c.cid)
        .ok_or(diesel::result::Error::NotFound)
}

fn search(conn: &mut SqliteConnection, title: i32, term: &str) -> ReadResult<Vec<Hit>> {
    let weights = if title == 0 { [4.0, 1.0] } else { [1.0, 4.0] };
    Ok(sql_query(
        "SELECT highlight(pragma_table_info, ?, '<', '>') AS marked,
                snippet(pragma_table_info, ?, '[', ']', '…', 4) AS excerpt
         FROM main.pragma_table_info WHERE pragma_table_info MATCH ?
         ORDER BY bm25(pragma_table_info, ?, ?), rowid",
    )
    .bind::<Integer, _>(title)
    .bind::<Integer, _>(title)
    .bind::<Text, _>(Pattern::Phrase(term))
    .bind::<Double, _>(weights[0])
    .bind::<Double, _>(weights[1])
    .load(conn)?)
}

#[test]
fn metadata_and_search_share_a_snapshot_during_a_concurrent_migration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         CREATE VIRTUAL TABLE pragma_table_info USING fts5(body, title);
         INSERT INTO pragma_table_info(rowid,body,title)
         VALUES (1,'old fern','plain'), (2,'plain','old fern');",
        )
        .unwrap();
    let db = block_on(Database::builder(&path).require_fts5(true).open()).unwrap();

    let before = block_on(db.read_with(move |conn| {
        let title = title_position(conn)?;
        writer
            .execute_batch(
                "BEGIN IMMEDIATE; DROP TABLE pragma_table_info;
             CREATE VIRTUAL TABLE pragma_table_info USING fts5(title, body);
             INSERT INTO pragma_table_info(rowid,title,body)
             VALUES (1,'plain','new fern'), (2,'new fern','plain'); COMMIT;",
            )
            .unwrap();
        search(conn, title, "fern")
    }))
    .unwrap();
    let after = block_on(db.read_with(|conn| {
        let title = title_position(conn)?;
        search(conn, title, "fern")
    }))
    .unwrap();

    for (hits, prefix) in [(before, "old"), (after, "new")] {
        assert_eq!(
            hits,
            [
                Hit {
                    marked: format!("{prefix} <fern>"),
                    excerpt: format!("{prefix} [fern]")
                },
                Hit {
                    marked: "plain".into(),
                    excerpt: "plain".into()
                },
            ]
        );
    }
    // Denying metadata must fail this read, never reuse yesterday's position.
    let denied = block_on(db.read_with(|conn| {
        conn.on_authorize(|action| match action {
            AuthorizerContext::Pragma(p) if p.name == Some("table_info") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        let title = title_position(conn)?;
        search(conn, title, "fern")
    }));
    assert_eq!(denied.unwrap_err().kind(), ErrorKind::Query);
    block_on(db.close()).unwrap();
}
