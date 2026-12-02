//! Inspect the installed schema and assert the rows returned by real queries.

use std::{error::Error, path::Path};

use database::{
    Database, ReadResult,
    diesel::{
        self,
        connection::SimpleConnection,
        prelude::*,
        sql_types::{BigInt, Integer, Nullable, Text},
        sqlite::Sqlite,
    },
};
use futures_executor::block_on;
use rusqlite::{Connection, OpenFlags};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Debug, PartialEq, QueryableByName)]
struct Column {
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Integer)]
    pk: i32,
    #[diesel(sql_type = Integer)]
    hidden: i32,
}

fn columns(conn: &mut SqliteConnection, table: &str) -> ReadResult<Vec<Column>> {
    Ok(diesel::sql_query(
        "SELECT name, pk, hidden FROM main.pragma_table_xinfo(?, 'main') ORDER BY cid",
    )
    .bind::<Text, _>(table)
    .load(conn)?)
}

#[derive(Debug, QueryableByName)]
struct Name {
    #[diesel(sql_type = Text)]
    name: String,
}

#[derive(Debug, QueryableByName)]
struct IndexTerm {
    #[diesel(sql_type = Integer)]
    cid: i32,
    #[diesel(sql_type = Nullable<Text>)]
    name: Option<String>,
}

#[derive(Debug, PartialEq, QueryableByName)]
struct Violation {
    #[diesel(sql_type = Text)]
    child: String,
    #[diesel(sql_type = Nullable<BigInt>)]
    rowid: Option<i64>,
    #[diesel(sql_type = Text)]
    parent: String,
    #[diesel(sql_type = Integer)]
    fkid: i32,
}

fn violations(db: &Database) -> ReadResult<Vec<Violation>> {
    block_on(db.read_with(|conn| {
        Ok(diesel::sql_query(
            "SELECT \"table\" AS child, rowid, parent, fkid FROM main.pragma_foreign_key_check(?, 'main')",
        )
        .bind::<Text, _>("child")
        .load(conn)?)
    }))
}

#[test]
fn schema_retains_key_order_generated_fields_and_null_violation_rowids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("catalogue.sqlite");
    let oracle = Connection::open(&path)?;
    oracle.execute_batch(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(code TEXT NOT NULL, tenant INTEGER NOT NULL,
           owner INTEGER NOT NULL REFERENCES parent(id), full_code TEXT AS (tenant || ':' || code) STORED,
           PRIMARY KEY(tenant, code)) WITHOUT ROWID;
         CREATE INDEX child_by_owner ON child(owner, lower(code), code);
         CREATE VIEW labelled AS SELECT full_code FROM child;
         CREATE TRIGGER reject_blank BEFORE INSERT ON child WHEN NEW.code = ''
           BEGIN SELECT RAISE(ABORT, 'blank code'); END;
         INSERT INTO parent VALUES (9);
         INSERT INTO child(code, tenant, owner) VALUES ('blue', 2, 9);",
    )?;
    let db = block_on(
        Database::builder(&path)
            .reader_temp_schema(
                "CREATE TEMP TABLE child(shadow INTEGER);
                 CREATE INDEX temp.child_by_owner ON child(shadow);
                 CREATE TEMP TABLE pragma_index_info(shadow);",
            )
            .open(),
    )?;
    let (objects, fields, index, unknown, shadow) = block_on(db.read_with(|conn| {
        let shadow =
            diesel::sql_query("SELECT name FROM main.pragma_index_info('child_by_owner', 'temp')")
                .get_result::<Name>(conn)?;
        let objects = diesel::sql_query(
            "SELECT type || ':' || name AS name FROM main.sqlite_schema
             WHERE name NOT GLOB 'sqlite_*' ORDER BY type, name",
        )
        .load::<Name>(conn)?;
        let index = diesel::sql_query(
            "SELECT cid, name FROM main.pragma_index_info(?, 'main') ORDER BY seqno",
        )
        .bind::<Text, _>("child_by_owner")
        .load::<IndexTerm>(conn)?;
        Ok((
            objects,
            columns(conn, "child")?,
            index,
            columns(conn, "child') OR 1=1 --")?,
            shadow.name,
        ))
    }))?;
    assert_eq!(shadow, "shadow");
    assert_eq!(
        objects
            .into_iter()
            .map(|item| item.name)
            .collect::<Vec<_>>(),
        [
            "index:child_by_owner",
            "table:child",
            "table:parent",
            "trigger:reject_blank",
            "view:labelled",
        ]
    );
    assert_eq!(
        fields
            .iter()
            .map(|field| (field.name.as_str(), field.pk, field.hidden))
            .collect::<Vec<_>>(),
        [
            ("code", 2, 0),
            ("tenant", 1, 0),
            ("owner", 0, 0),
            ("full_code", 0, 3)
        ]
    );
    assert_eq!(
        index
            .iter()
            .map(|term| (term.cid, term.name.as_deref()))
            .collect::<Vec<_>>(),
        [(2, Some("owner")), (-2, None), (0, Some("code"))]
    );
    assert!(unknown.is_empty());
    assert!(violations(&db)?.is_empty());
    assert_eq!(
        oracle.query_row("SELECT full_code FROM labelled", [], |row| row
            .get::<_, String>(0))?,
        "2:blue"
    );

    // Simulate a file supplied by another application that did not enforce foreign keys.
    oracle.execute_batch(
        "PRAGMA foreign_keys = OFF;
                          INSERT INTO child(code, tenant, owner) VALUES ('lost', 2, 404);",
    )?;
    let found = violations(&db)?;
    let independent = oracle.query_row("PRAGMA main.foreign_key_check(child)", [], |row| {
        Ok(Violation {
            child: row.get(0)?,
            rowid: row.get(1)?,
            parent: row.get(2)?,
            fkid: row.get(3)?,
        })
    })?;
    assert_eq!(
        found,
        [Violation {
            child: "child".into(),
            rowid: None,
            parent: "parent".into(),
            fkid: 0
        }]
    );
    assert_eq!(found, [independent]);
    block_on(db.close())?;
    Ok(())
}

diesel::table! {
    entry(id) {
        id -> Integer,
        bucket -> Text,
        score -> Integer,
        title -> Text,
    }
}

diesel::table! {
    bucket_info(code) {
        code -> Text,
        label -> Nullable<Text>,
    }
}

diesel::table! {
    page(code) {
        code -> Text,
    }
}

diesel::allow_tables_to_appear_in_same_query!(entry, bucket_info);

#[derive(Debug, PartialEq, Queryable)]
struct Bucket {
    code: String,
    label: Option<String>,
}

fn check_page_and_projection(db: &Database) -> Result<()> {
    use self::entry::dsl::*;

    let page_size = |bound: i32, limit: i64| {
        block_on(db.read_with(move |conn| {
            let groups = entry
                .filter(score.ge(bound))
                .group_by(bucket)
                .select((bucket,))
                .order(bucket)
                .limit(limit);
            Ok(database::relational::cte(page::table, groups)
                .apply(page::table.count())
                .get_result::<i64>(conn)?)
        }))
    };
    assert_eq!(page_size(0, 8)?, 2);
    assert_eq!(page_size(0, 1)?, 1);
    assert_eq!(page_size(0, 0)?, 0);
    assert_eq!(page_size(99, 8)?, 0);

    let (rows, ranked, first) = block_on(db.read_with(|conn| {
        let report = || {
            entry
                .left_join(bucket_info::table.on(bucket.eq(bucket_info::code)))
                .order(id)
                .select((
                    id,
                    (bucket_info::code, bucket_info::label).nullable(),
                    score.ge(7),
                ))
        };
        let reordered = report().select((score.ge(7), id)).order((score.desc(), id));
        Ok((
            report().load::<(i32, Option<Bucket>, bool)>(conn)?,
            reordered.load::<(bool, i32)>(conn)?,
            reordered.first::<(bool, i32)>(conn)?,
        ))
    }))?;
    let mine = || {
        Some(Bucket {
            code: "mine".into(),
            label: None,
        })
    };
    assert_eq!(
        rows,
        [(1, mine(), false), (2, mine(), true), (3, None, true)]
    );
    assert_eq!(ranked, [(true, 3), (true, 2), (false, 1)]);
    assert_eq!(first, (true, 3));
    Ok(())
}

fn independent_rows(path: &Path) -> rusqlite::Result<Vec<(i32, String)>> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut query = connection
        .prepare("SELECT id, title FROM entry WHERE bucket=?1 ORDER BY score DESC, id")?;
    query
        .query_map(["mine"], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

#[test]
fn assert_results_first_including_dml_and_check_diagnostic_shape_separately() -> Result<()> {
    use self::entry::dsl::*;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("queries.sqlite");
    let db = block_on(Database::builder(&path).create_if_missing(true).open())?;
    block_on(db.write(|conn| conn.batch_execute(
        "CREATE TABLE entry(id INTEGER PRIMARY KEY, bucket TEXT NOT NULL, score INTEGER, title TEXT);
         INSERT INTO entry VALUES (1, 'mine', 4, 'first'), (2, 'mine', 7, 'second'), (3, 'other', 8, 'third');
         CREATE TABLE bucket_info(code TEXT PRIMARY KEY, label TEXT) WITHOUT ROWID;
         INSERT INTO bucket_info VALUES ('mine', NULL);",
    )))?;
    check_page_and_projection(&db)?;
    let ranked = |value: &'static str| {
        entry
            .filter(bucket.eq(value))
            .order((score.desc(), id.asc()))
            .select((id, title))
    };
    let rows = block_on(db.read_with(move |conn| Ok(ranked("mine").load::<(i32, String)>(conn)?)))?;
    assert_eq!(rows, [(2, "second".into()), (1, "first".into())]);
    assert_eq!(rows, independent_rows(&path)?);
    let empty =
        block_on(db.read_with(move |conn| Ok(ranked("missing").load::<(i32, String)>(conn)?)))?;
    assert!(empty.is_empty());

    let (wrong_order, wrong_projection, wrong_bind) = block_on(db.read_with(move |conn| {
        Ok((
            ranked("mine").order(id.asc()).load::<(i32, String)>(conn)?,
            ranked("mine")
                .select((id, bucket))
                .load::<(i32, String)>(conn)?,
            ranked("other").load::<(i32, String)>(conn)?,
        ))
    }))?;
    for wrong in [wrong_order, wrong_projection, wrong_bind] {
        assert_ne!(rows, wrong);
    }
    let error = block_on(db.read_with(|conn| {
        Ok(diesel::sql_query("SELECT name FROM missing_catalogue").load::<Name>(conn)?)
    }))
    .unwrap_err();
    assert_eq!(error.kind(), database::ErrorKind::Query);
    assert!(
        error
            .source()
            .unwrap()
            .to_string()
            .contains("no such table: missing_catalogue")
    );

    let returned = block_on(db.write(|conn| {
        diesel::update(entry.find(1))
            .set(score.eq(12))
            .returning((id, score))
            .get_result::<(i32, i32)>(conn)
    }))?;
    assert_eq!(returned, (1, 12));
    assert_eq!(
        independent_rows(&path)?,
        [(1, "first".into()), (2, "second".into())]
    );

    // Render the same typed query with a synthetic value. Never format the user's bind.
    let shape = diesel::debug_query::<Sqlite, _>(&ranked("<redacted>")).to_string();
    assert!(shape.contains("ORDER BY") && shape.contains('?') && shape.contains("<redacted>"));
    block_on(db.close())?;
    Ok(())
}
