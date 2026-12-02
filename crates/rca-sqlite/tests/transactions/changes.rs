//! Saves an ordered collection and its children without breaking their identities.

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::result::{DatabaseErrorKind, EmptyChangeset, Error as DieselError};
use diesel::upsert::excluded;
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection as Oracle;

diesel::table! {
    sets (id) {
        id -> Integer,
        slug -> Text,
        title -> Text,
    }
}

diesel::table! {
    items (set_id, position) {
        set_id -> Integer,
        position -> Integer,
        label -> Text,
    }
}

/// A missing title means this changeset has no assignments.
#[derive(AsChangeset)]
#[diesel(table_name = sets)]
struct Rename<'a> {
    title: Option<&'a str>,
}

fn insert_item(
    conn: &mut SqliteConnection,
    id: i32,
    position: i32,
    label: &str,
) -> QueryResult<usize> {
    diesel::insert_into(items::table)
        .values((
            items::set_id.eq(id),
            items::position.eq(position),
            items::label.eq(label),
        ))
        .execute(conn)
}

/// Uses the generated or existing ID returned by this exact upsert.
fn replace(
    conn: &mut SqliteConnection,
    slug: &str,
    title: &str,
    children: &[(i32, &str)],
) -> QueryResult<i32> {
    let id = diesel::insert_into(sets::table)
        .values((sets::slug.eq(slug), sets::title.eq(title)))
        .on_conflict(sets::slug)
        .do_update()
        .set(sets::title.eq(excluded(sets::title)))
        .returning(sets::id)
        .get_result(conn)?;
    diesel::delete(items::table.filter(items::set_id.eq(id))).execute(conn)?;
    for &(position, label) in children {
        insert_item(conn, id, position, label)?;
    }
    Ok(id)
}

/// Reads both tables separately; missing parents cannot hide leftover children.
#[derive(Debug, PartialEq, Eq)]
struct Rows {
    parents: Vec<(i32, String, String)>,
    children: Vec<(i32, i32, String)>,
}

fn rows(oracle: &Oracle) -> Rows {
    let parents = oracle
        .prepare("SELECT id, slug, title FROM sets ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let children = oracle
        .prepare("SELECT set_id, position, label FROM items ORDER BY set_id, position")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    Rows { parents, children }
}

/// Reads the same position under two different parents and one missing position.
fn lookup(db: &Database, main: i32, other: i32) -> (String, String, Option<String>) {
    block_on(db.read_with(move |conn| {
        Ok((
            items::table
                .find((main, 1))
                .select(items::label)
                .first(conn)?,
            items::table
                .find((other, 1))
                .select(items::label)
                .first(conn)?,
            items::table
                .find((other, 2))
                .select(items::label)
                .first::<String>(conn)
                .optional()?,
        ))
    }))
    .unwrap()
}

#[test]
fn replaces_children_under_a_stable_parent_and_preserves_both_rollback_boundaries() {
    const SCHEMA: &str =
        "CREATE TABLE sets(id INTEGER PRIMARY KEY, slug TEXT NOT NULL UNIQUE, title TEXT NOT NULL);
         CREATE TABLE items(set_id INTEGER NOT NULL REFERENCES sets(id),
             position INTEGER NOT NULL, label TEXT NOT NULL, PRIMARY KEY(set_id, position));";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sets.sqlite");
    let db = block_on(
        Database::builder(&path)
            .create_if_missing(true)
            .migrate(|conn| conn.batch_execute(SCHEMA))
            .open(),
    )
    .unwrap();
    let oracle = Oracle::open(&path).unwrap();
    let (main, other) = block_on(db.write(|conn| {
        Ok::<_, DieselError>((
            replace(conn, "work", "Initial", &[(1, "Remove"), (8, "Replace")])?,
            replace(conn, "home", "Unrelated", &[(1, "Retain")])?,
        ))
    }))
    .unwrap();
    assert_ne!(main, other);

    let replaced = block_on(db.write(|conn| {
        let id = replace(conn, "work", "Revised", &[(1, "First")])?;
        let inner = conn.transaction::<(), DieselError, _>(|conn| {
            diesel::update(sets::table.find(id))
                .set(sets::title.eq("Discard"))
                .execute(conn)?;
            insert_item(conn, id, 2, "Discard")?;
            Err(DieselError::RollbackTransaction)
        });
        assert!(matches!(inner, Err(DieselError::RollbackTransaction)));
        insert_item(conn, id, 2, "After savepoint")?;
        Ok::<_, DieselError>(id)
    }))
    .unwrap();
    assert_eq!(replaced, main);
    let expected = Rows {
        parents: vec![
            (main, "work".into(), "Revised".into()),
            (other, "home".into(), "Unrelated".into()),
        ],
        children: vec![
            (main, 1, "First".into()),
            (main, 2, "After savepoint".into()),
            (other, 1, "Retain".into()),
        ],
    };
    assert_eq!(rows(&oracle), expected);

    assert_eq!(
        lookup(&db, main, other),
        ("First".to_owned(), "Retain".to_owned(), None)
    );

    let empty = block_on(db.write(move |conn| {
        diesel::update(sets::table.find(main))
            .set(Rename { title: None })
            .execute(conn)
    }))
    .unwrap_err();
    assert!(
        matches!(empty, WriteError::Rejected(DieselError::QueryBuilderError(ref cause)) if cause.is::<EmptyChangeset>())
    );
    let unmatched = block_on(db.write(|conn| {
        diesel::update(sets::table.filter(sets::slug.eq("missing")))
            .set(Rename {
                title: Some("Unused"),
            })
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(unmatched, 0);
    assert_eq!(rows(&oracle), expected);

    // The conflicting child comes after the parent edit, deletion, and first insert.
    let failed = block_on(db.write(|conn| {
        replace(
            conn,
            "work",
            "Not committed",
            &[(4, "Partial"), (4, "Duplicate")],
        )
    }))
    .unwrap_err();
    assert!(matches!(
        failed,
        WriteError::Rejected(DieselError::DatabaseError(
            DatabaseErrorKind::UniqueViolation,
            _
        ))
    ));
    block_on(db.close()).unwrap();
    assert_eq!(rows(&oracle), expected);
}
