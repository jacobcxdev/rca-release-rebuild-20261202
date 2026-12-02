//! Checks data that predates the owner and callbacks that belong to each connection.

use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Integer, Text},
    sqlite::SqliteAggregateFunction,
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Operation, ReadError, ReadResult};
use rusqlite::Connection;

use crate::Native;

/// Changes a parent key's column name without letting a cascading drop erase children.
fn upgrade(conn: &mut SqliteConnection) -> ReadResult<()> {
    let version = diesel::sql_query("SELECT user_version AS value FROM pragma_user_version")
        .get_result::<Native>(conn)?
        .value;
    match version {
        2 => return Ok(()),
        1 => {}
        _ => {
            return Err(ReadError::application(std::io::Error::other(
                "unsupported schema version",
            )));
        }
    }
    conn.batch_execute(
        "CREATE TABLE new_lists(uuid BLOB PRIMARY KEY NOT NULL, title TEXT NOT NULL);
         CREATE TABLE new_cards(id INTEGER PRIMARY KEY, list_id BLOB REFERENCES new_lists(uuid)
                                ON DELETE CASCADE, body TEXT NOT NULL);
         INSERT INTO new_lists SELECT legacy_key, title FROM lists;
         INSERT INTO new_cards SELECT id, list_id, body FROM cards;
         DROP TABLE cards; DROP TABLE lists;
         ALTER TABLE new_lists RENAME TO lists;
         ALTER TABLE new_cards RENAME TO cards;
         CREATE UNIQUE INDEX list_title ON lists(title);
         CREATE VIRTUAL TABLE search USING fts5(body,content='cards',content_rowid='id');
         CREATE TRIGGER inserted AFTER INSERT ON cards BEGIN
             INSERT INTO search(rowid,body) VALUES(new.id,new.body); END;
         CREATE TRIGGER removed AFTER DELETE ON cards BEGIN
             INSERT INTO search(search,rowid,body) VALUES('delete',old.id,old.body); END;
         CREATE TRIGGER edited AFTER UPDATE ON cards BEGIN
             INSERT INTO search(search,rowid,body) VALUES('delete',old.id,old.body);
             INSERT INTO search(rowid,body) VALUES(new.id,new.body); END;
         INSERT INTO search(search) VALUES('rebuild');
         PRAGMA user_version=2;",
    )?;
    Ok(())
}

fn matches(oracle: &Connection, term: &str) -> Vec<i64> {
    oracle
        .prepare("SELECT rowid FROM search WHERE search MATCH ? ORDER BY rowid")
        .unwrap()
        .query_map([term], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn parent_rebuild_keeps_dependants_and_indexes_old_and_new_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("installed.sqlite");
    let oracle = Connection::open(&path).unwrap();
    let uuid = [
        0x13_u8, 0xFD, 0, 0x82, 1, 5, 8, 13, 21, 34, 55, 89, 144, 233, 0, 0xFF,
    ];
    oracle
        .execute_batch(
            "PRAGMA foreign_keys=ON;
         CREATE TABLE lists(legacy_key BLOB NOT NULL PRIMARY KEY, title TEXT NOT NULL);
         CREATE TABLE cards(id INTEGER PRIMARY KEY, list_id BLOB REFERENCES lists(legacy_key)
                            ON DELETE CASCADE, body TEXT NOT NULL);
         PRAGMA user_version=1;",
        )
        .unwrap();
    oracle
        .execute("INSERT INTO lists VALUES(?, 'Garden')", [uuid.as_slice()])
        .unwrap();
    oracle
        .execute(
            "INSERT INTO cards VALUES(17, ?, 'pear tree')",
            [uuid.as_slice()],
        )
        .unwrap();
    oracle
        .execute("INSERT INTO cards VALUES(73, NULL, 'plum tree')", [])
        .unwrap();

    let db = block_on(
        Database::builder(&path)
            .require_fts5(true)
            .migrate(upgrade)
            .open(),
    )
    .unwrap();
    let rows = oracle
        .prepare("SELECT id,list_id,body FROM cards ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (17, Some(uuid.to_vec()), "pear tree".to_owned()),
            (73, None, "plum tree".to_owned())
        ]
    );
    let installed: (i32, Vec<u8>, i32) = oracle.query_row(
        "SELECT (SELECT user_version FROM pragma_user_version), uuid,
         (SELECT count(*) FROM pragma_foreign_key_check) FROM lists INDEXED BY list_title WHERE title='Garden'",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(installed, (2, uuid.to_vec(), 0));
    assert_eq!(matches(&oracle, "tree"), [17, 73]);

    block_on(db.write(|conn| {
        conn.batch_execute(
            "UPDATE cards SET body='pear fruit' WHERE id=17; DELETE FROM cards WHERE id=73;
         INSERT INTO cards(body) VALUES('apple tree')",
        )
    }))
    .unwrap();
    assert_eq!(matches(&oracle, "pear"), [17]);
    assert_eq!(matches(&oracle, "plum"), Vec::<i64>::new());
    assert_eq!(matches(&oracle, "tree"), [18]);
    block_on(db.close()).unwrap();
    let reopened = block_on(
        Database::builder(&path)
            .require_fts5(true)
            .migrate(upgrade)
            .open(),
    )
    .unwrap();
    block_on(reopened.close()).unwrap();
    oracle.execute_batch("PRAGMA user_version=3").unwrap();
    let refused = block_on(Database::builder(&path).migrate(upgrade).open()).unwrap_err();
    assert_eq!(refused.operation(), Operation::Migrate);
    let version: i32 = oracle
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
    assert_eq!(matches(&oracle, "tree"), [18]);
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn size_name(value: Text) -> Integer;
    #[aggregate]
    fn count_short(value: Text) -> Integer;
}

#[derive(Default)]
struct CountShort(i32);

impl SqliteAggregateFunction<String> for CountShort {
    type Output = i32;

    fn step(&mut self, args: String) {
        self.0 = self.0.saturating_add(i32::from(args.len() <= 2));
    }

    fn finalize(aggregator: Option<Self>) -> i32 {
        aggregator.unwrap_or_default().0
    }
}

fn install(conn: &mut SqliteConnection) -> QueryResult<()> {
    size_name_utils::register_impl(conn, |name: String| {
        i32::try_from(name.len()).unwrap_or(i32::MAX)
    })?;
    count_short_utils::register_impl::<CountShort, _>(conn)?;
    // Diesel 2.4 passes SQLite's right operand first.
    // The index and the independent expected order both use ascending length.
    conn.register_collation("length_then_name", |right, left| {
        (left.len(), left).cmp(&(right.len(), right))
    })
}

#[derive(Debug, QueryableByName, PartialEq, Eq)]
struct Summary {
    #[diesel(sql_type = Text)]
    names: String,
    #[diesel(sql_type = Integer)]
    shortest: i32,
    #[diesel(sql_type = Integer)]
    short: i32,
}

fn summary(conn: &mut SqliteConnection) -> QueryResult<Summary> {
    diesel::sql_query(
        "SELECT group_concat(name, ',' ORDER BY name COLLATE length_then_name) AS names,
         min(size_name(name)) AS shortest, count_short(name) AS short FROM names",
    )
    .get_result(conn)
}

#[test]
fn reopened_reader_and_writer_both_use_scalar_aggregate_and_collation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("functions.sqlite");
    for first in [true, false] {
        let mut builder = Database::builder(&path).configure_connections(install);
        if first {
            builder = builder.create_if_missing(true).migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE names(name TEXT NOT NULL COLLATE length_then_name);
                     CREATE INDEX ordered ON names(name);
                     INSERT INTO names VALUES('aa'),('z'),('long');",
                )
            });
        }
        let db = block_on(builder.open()).unwrap();
        let expected = Summary {
            names: "z,aa,long".to_owned(),
            shortest: 1,
            short: 2,
        };
        assert_eq!(block_on(db.write(summary)).unwrap(), expected);
        assert_eq!(
            block_on(db.read_with(|conn| Ok(summary(conn)?))).unwrap(),
            expected
        );
        // NULL cannot decode as the function's required Rust string argument.
        let invalid = block_on(db.read_with(|conn| {
            Ok(diesel::sql_query("SELECT size_name(NULL) AS value")
                .get_result::<Native>(conn)?
                .value)
        }))
        .unwrap_err();
        assert_eq!(invalid.kind(), ErrorKind::Query);
        assert_eq!(
            block_on(db.read_with(|conn| Ok(summary(conn)?))).unwrap(),
            expected
        );
        block_on(db.close()).unwrap();
    }
}
