//! Copies a computed projection in SQLite without loading its input into Rust.

use diesel::{
    dsl::sql,
    prelude::*,
    sql_types::{Double, Integer, Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection;

diesel::table! {
    samples(id) {
        id -> Integer,
        label -> Nullable<Text>,
        class -> Integer,
        score -> Double,
        active -> Bool,
    }
}

diesel::table! {
    reports(id) {
        id -> Integer,
        label -> Text,
        class -> Text,
        units -> Integer,
        source -> Text,
    }
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn ifnull(value: Nullable<Text>, fallback: Text) -> Text;
    fn trim(value: Text) -> Text;
    fn replace(value: Text, needle: Text, replacement: Text) -> Text;
    fn substr(value: Text, start: Integer, length: Integer) -> Text;
    fn lower(value: Text) -> Text;
    fn upper(value: Text) -> Text;
    fn abs(value: Double) -> Double;
    fn round(value: Double) -> Double;
    fn hex(value: Nullable<Text>) -> Text;
    fn quote(value: Nullable<Text>) -> Text;
}

fn copy(db: &Database, through: i32) -> usize {
    use samples::dsl as input;

    block_on(db.write(move |conn| {
        let name = || trim(ifnull(input::label, "Unknown"));
        let label = upper(substr(name(), 1, 2))
            .concat(":")
            .concat(lower(replace(name(), "-", "_")));
        // SQLite's simple CASE compares one operand against each bound match.
        let class = sql::<Text>("CASE samples.class WHEN ")
            .bind::<Integer, _>(7)
            .sql(" THEN 'fast' WHEN ")
            .bind::<Integer, _>(8)
            .sql(" THEN 'slow' ELSE 'other' END");
        let units = round(abs(input::score)).fallible_cast::<Integer>();
        let source = hex(input::label).concat(":").concat(quote(input::label));
        let selected = input::samples
            .filter(input::active.and(input::id.le(through)))
            .filter(input::score.lt(0.0).or(input::score.ge(2.0)))
            .select((source, units, class, input::id, label));
        diesel::insert_into(reports::table)
            .values(selected)
            .into_columns((
                reports::source,
                reports::units,
                reports::class,
                reports::id,
                reports::label,
            ))
            .execute(conn)
    }))
    .unwrap()
}

/// Updates matching rows from the head and, when selected, a second source arm.
fn update_from_selected(db: &Database, head: i32, tail: Option<i32>) -> usize {
    block_on(db.write(move |conn| {
        let last = if tail.is_some() {
            "UNION ALL SELECT * FROM reports WHERE id=?"
        } else {
            // Without a tail this WHERE belongs to the head, not the nested query.
            "WHERE 1"
        };
        let statement = diesel::sql_query(format!(
            "INSERT INTO reports SELECT * FROM (SELECT * FROM reports WHERE id=?) {last}
             ON CONFLICT(id) DO UPDATE SET units=excluded.units+10"
        ))
        .bind::<Integer, _>(head);
        if let Some(id) = tail {
            statement.bind::<Integer, _>(id).execute(conn)
        } else {
            statement.execute(conn)
        }
    }))
    .unwrap()
}

#[test]
fn an_insert_select_copies_only_matching_rows_and_reuses_the_projection_in_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reports.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT, class INTEGER NOT NULL,
                              score REAL NOT NULL, active INTEGER NOT NULL);
         CREATE TABLE reports(id INTEGER PRIMARY KEY, label TEXT NOT NULL, class TEXT NOT NULL,
                              units INTEGER NOT NULL, source TEXT NOT NULL);
         INSERT INTO samples VALUES (1,NULL,7,-1.75,1),(2,' a''B- ',8,2.1,1),(3,'',9,-3.2,1),
                                    (4,'inactive',7,-2,0),(5,'low',7,0.1,1),(6,'late',7,-7,1);",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    assert_eq!(copy(&db, 0), 0);
    assert_eq!(copy(&db, 5), 3);

    let copied = block_on(db.write(|conn| {
        use self::reports::dsl::*;
        let selected = reports.filter(id.eq(2)).select((
            id * 2 + 100 - 1,
            label.concat(" copy"),
            class,
            units,
            source,
        ));
        diesel::insert_into(reports)
            .values(selected)
            .into_columns((id, label, class, units, source))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(copied, 1);
    let ambiguous = block_on(db.write(|conn| {
        diesel::sql_query(
            "INSERT INTO reports SELECT * FROM reports
             ON CONFLICT(id) DO UPDATE SET units=0",
        )
        .execute(conn)
    }))
    .unwrap_err();
    let WriteError::Rejected(diesel::result::Error::DatabaseError(_, details)) = ambiguous else {
        panic!("expected SQLite to reject the ambiguous SELECT")
    };
    assert!(details.message().contains("near \"DO\": syntax error"));
    assert_eq!(update_from_selected(&db, 1, Some(2)), 2);
    assert_eq!(update_from_selected(&db, 3, None), 1);
    block_on(db.close()).unwrap();

    let rows = oracle
        .prepare("SELECT id,label,class,units,source FROM reports ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i32>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (1, "UN:unknown", "fast", 12, ":NULL"),
            (2, "A':a'b_", "slow", 12, "206127422D20:' a''B- '"),
            (3, ":", "other", 13, ":''"),
            (103, "A':a'b_ copy", "slow", 2, "206127422D20:' a''B- '"),
        ]
        .map(|(id, label, class, units, source)| (
            id,
            label.to_owned(),
            class.to_owned(),
            units,
            source.to_owned()
        ))
    );
}
