//! Compares statement results and connection-local schema effects with independent stored rows.

use diesel::{connection::SimpleConnection, prelude::*, result::Error as DieselError};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection;

diesel::table! {
    incoming(id) {
        id -> Integer,
    }
}

diesel::table! {
    bins(id) {
        id -> Integer,
        amount -> Integer,
        revision -> Integer,
    }
}

#[derive(Debug, PartialEq, Eq, Queryable, Selectable)]
#[diesel(table_name = bins)]
struct Bin {
    id: i32,
    amount: i32,
    revision: i32,
}

#[derive(AsChangeset)]
#[diesel(table_name = bins)]
struct Edit {
    amount: Option<i32>,
}

fn values(rows: Vec<Bin>) -> Vec<(i32, i32, i32)> {
    let mut rows: Vec<_> = rows
        .into_iter()
        .map(|r| (r.id, r.amount, r.revision))
        .collect();
    rows.sort_unstable(); // RETURNING has no row-order contract.
    rows
}

fn stored(oracle: &Connection) -> Vec<(i32, i32, i32)> {
    oracle
        .prepare("SELECT id,amount,revision FROM main.bins ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn returning_projects_statement_rows_not_after_trigger_effects_or_a_commit_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bins.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE incoming(id INTEGER PRIMARY KEY); INSERT INTO incoming VALUES(53),(11);
         CREATE TABLE bins(id INTEGER PRIMARY KEY,amount INTEGER NOT NULL DEFAULT 7,
                           revision INTEGER NOT NULL DEFAULT 0);
         CREATE TRIGGER revised AFTER UPDATE OF amount ON bins BEGIN
            UPDATE bins SET revision=revision+1 WHERE id=NEW.id;
         END;",
        )
        .unwrap();
    let db = block_on(Database::open(&path)).unwrap();
    let (generated, single) = block_on(db.write(|conn| -> QueryResult<_> {
        let named = diesel::insert_into(bins::table)
            .values(incoming::table.select(incoming::id))
            .into_columns(bins::id)
            .returning(Bin::as_returning())
            .get_results::<Bin>(conn)?;
        let pair = diesel::insert_into(bins::table)
            .values(bins::id.eq(80))
            .returning((bins::amount, bins::id))
            .get_result::<(i32, i32)>(conn)?;
        Ok((named, pair))
    }))
    .unwrap();
    assert_eq!(values(generated), [(11, 7, 0), (53, 7, 0)]);
    assert_eq!(single, (7, 80));
    assert_eq!(stored(&oracle), [(11, 7, 0), (53, 7, 0), (80, 7, 0)]);

    let (edited, single) = block_on(db.write(|conn| -> QueryResult<_> {
        let named = diesel::update(bins::table.filter(bins::id.lt(80)))
            .set(bins::amount.eq(19))
            .returning(Bin::as_returning())
            .get_results::<Bin>(conn)?;
        let pair = diesel::update(bins::table.find(80))
            .set(bins::amount.eq(41))
            .returning((bins::revision, bins::amount))
            .get_result::<(i32, i32)>(conn)?;
        Ok((named, pair))
    }))
    .unwrap();
    assert_eq!(values(edited), [(11, 19, 0), (53, 19, 0)]);
    assert_eq!(single, (0, 41));
    let committed = [(11, 19, 1), (53, 19, 1), (80, 41, 1)];
    assert_eq!(stored(&oracle), committed);

    // None is an omitted assignment, not a valid UPDATE affecting zero rows.
    let empty = block_on(db.write(|conn| {
        diesel::update(bins::table.find(11))
            .set(Edit { amount: None })
            .returning(Bin::as_returning())
            .get_results::<Bin>(conn)
    }))
    .unwrap_err();
    assert!(
        matches!(empty, WriteError::Rejected(DieselError::QueryBuilderError(cause))
        if cause.is::<diesel::result::EmptyChangeset>())
    );
    let unmatched = block_on(db.write(|conn| {
        diesel::update(bins::table.find(0))
            .set(bins::amount.eq(19))
            .returning(Bin::as_returning())
            .get_results::<Bin>(conn)
    }))
    .unwrap();
    assert_eq!(unmatched, Vec::<Bin>::new());

    let delete_pair = |conn: &mut SqliteConnection| {
        diesel::delete(bins::table.find(80))
            .returning((bins::amount, bins::id))
            .get_result::<(i32, i32)>(conn)
    };
    let rollback = block_on(db.write(move |conn| {
        assert_eq!(delete_pair(conn)?, (41, 80));
        Err::<(), _>(DieselError::RollbackTransaction)
    }));
    assert!(matches!(
        rollback,
        Err(WriteError::Rejected(DieselError::RollbackTransaction))
    ));
    assert_eq!(stored(&oracle), committed);
    let (deleted, single) = block_on(db.write(move |conn| -> QueryResult<_> {
        let named = diesel::delete(bins::table.filter(bins::id.lt(80)))
            .returning(Bin::as_returning())
            .get_results::<Bin>(conn)?;
        Ok((named, delete_pair(conn)?))
    }))
    .unwrap();
    assert_eq!(values(deleted), [(11, 19, 1), (53, 19, 1)]);
    assert_eq!(single, (41, 80));
    assert_eq!(stored(&oracle).first(), None);
    block_on(db.close()).unwrap();
}

fn read_counts(db: &Database) -> Vec<(i32, i32)> {
    block_on(db.read_with(|conn| {
        use diesel::{dsl::sql, sql_types::Integer};
        Ok(
            sql::<(Integer, Integer)>("SELECT id,n FROM temp.counts ORDER BY id")
                .load::<(i32, i32)>(conn)?,
        )
    }))
    .unwrap()
}

fn physical_counts(oracle: &Connection) -> Vec<(i32, i32)> {
    oracle
        .prepare(
            "SELECT owners.id,COUNT(links.id) FROM main.owners
        LEFT JOIN main.links ON links.owner=owners.id GROUP BY owners.id ORDER BY owners.id",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn conditional_temp_objects_preserve_their_namesakes_and_update_both_owners() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owners.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE owners(id INTEGER PRIMARY KEY,n INTEGER NOT NULL);
         CREATE TABLE links(id INTEGER PRIMARY KEY,owner INTEGER NOT NULL REFERENCES owners(id));
         CREATE TABLE history(owner INTEGER);
         INSERT INTO owners VALUES(1,1),(2,1),(3,1);
         INSERT INTO links VALUES(10,1),(20,2),(30,3);
         CREATE VIEW counts AS SELECT COUNT(*) AS visits FROM history;
         CREATE TRIGGER moved AFTER UPDATE OF owner ON links BEGIN
            INSERT INTO history VALUES(NEW.owner);
         END;",
        )
        .unwrap();
    let db = block_on(
        Database::builder(&path)
            .reader_temp_schema(
                "CREATE TEMP VIEW counts AS SELECT -1 AS id,-1 AS n;
             DROP VIEW IF EXISTS temp.counts; DROP VIEW IF EXISTS temp.counts;
             CREATE TEMP VIEW IF NOT EXISTS counts AS SELECT id,n FROM main.owners;
             CREATE TEMP VIEW IF NOT EXISTS counts AS SELECT -2 AS id,-2 AS n;",
            )
            .writer_temp_schema(
                "CREATE TEMP TRIGGER IF NOT EXISTS moved AFTER UPDATE OF owner ON main.links
                WHEN OLD.owner IS NOT NEW.owner BEGIN
                UPDATE owners SET n=n-1 WHERE id=OLD.owner;
                UPDATE owners SET n=n+1 WHERE id=NEW.owner;
             END;
             CREATE TEMP TRIGGER IF NOT EXISTS moved AFTER UPDATE OF owner ON main.links BEGIN
                SELECT RAISE(ABORT,'replaced the existing TEMP trigger');
             END;",
            )
            .open(),
    )
    .unwrap();
    let visits = || {
        oracle
            .query_row("SELECT visits FROM main.counts", [], |r| r.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(read_counts(&db), [(1, 1), (2, 1), (3, 1)]);

    block_on(db.write(|conn| conn.batch_execute("UPDATE main.links SET owner=2 WHERE id=10")))
        .unwrap();
    assert_eq!(read_counts(&db), [(1, 0), (2, 2), (3, 1)]);
    assert_eq!(read_counts(&db), physical_counts(&oracle));
    assert_eq!(visits(), 1);

    // Remove only the writer-local maintenance; the durable trigger and view survive.
    block_on(db.write(|conn| {
        conn.batch_execute(
            "DROP TRIGGER IF EXISTS temp.moved; DROP TRIGGER IF EXISTS temp.moved;
         UPDATE main.links SET owner=3 WHERE id=10;",
        )
    }))
    .unwrap();
    assert_eq!(read_counts(&db), [(1, 0), (2, 2), (3, 1)]);
    assert_eq!(physical_counts(&oracle), [(1, 0), (2, 1), (3, 2)]);
    assert_eq!(visits(), 2);
    block_on(db.close()).unwrap();
}
