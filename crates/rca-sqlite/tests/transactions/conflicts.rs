//! Checks statement conflict policies against independently stored rows.

use diesel::connection::SimpleConnection;
use futures_executor::block_on;
use rca_sqlite::Database;
use rusqlite::Connection;

#[test]
fn multi_row_conflicts_preserve_their_statement_and_transaction_boundaries() {
    // REPLACE deletes the conflicting parent, including its child. An upsert
    // would keep the child. The final column counts committed insert triggers.
    for (policy, caught, expected, children, inserts) in [
        ("ABORT", true, "original,before", 1, 1),
        ("FAIL", true, "original,before,first", 1, 2),
        ("IGNORE", true, "original,before,first,last", 1, 3),
        ("REPLACE", true, "new,before,first,last", 0, 4),
        ("ROLLBACK", true, "original", 1, 0),
        ("ABORT", false, "original", 1, 0),
        ("FAIL", false, "original", 1, 0),
        ("ROLLBACK", false, "original", 1, 0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("parents.sqlite");
        let oracle = Connection::open(&path).unwrap();
        oracle
            .execute_batch(
                "CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
                 CREATE TABLE child(parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE);
                 INSERT INTO parent VALUES (1, 'original');
                 INSERT INTO child VALUES (1);
                 CREATE TABLE inserted(id INTEGER);
                 CREATE TRIGGER new_parent AFTER INSERT ON parent BEGIN
                     INSERT INTO inserted VALUES (NEW.id);
                 END;",
            )
            .unwrap();
        let db = block_on(Database::open(&path)).unwrap();
        let (report, observed) = std::sync::mpsc::channel();
        let receipt = block_on(db.write(move |conn| {
            conn.batch_execute("INSERT INTO parent VALUES (2, 'before')")?;
            let result = conn.batch_execute(&format!(
                "INSERT OR {policy} INTO parent VALUES (3, 'first'), (1, 'new'), (4, 'last')"
            ));
            report.send(result.is_ok()).unwrap();
            if caught { Ok(()) } else { result }
        }));
        assert_eq!(
            observed.recv().unwrap(),
            matches!(policy, "IGNORE" | "REPLACE"),
            "{policy}"
        );
        assert_eq!(receipt.is_ok(), caught && policy != "ROLLBACK", "{policy}");

        let stored: (String, i32, i32) = oracle
            .query_row(
                "SELECT group_concat(name, ',' ORDER BY id),
                        (SELECT count(*) FROM child), (SELECT count(*) FROM inserted)
                 FROM parent",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(stored, (expected.to_owned(), children, inserts), "{policy}");
    }
}

#[test]
fn nested_rejection_does_not_revive_an_implicitly_rolled_back_write() {
    use diesel::{Connection as _, RunQueryDsl, result::Error};

    for full_rollback in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.sqlite");
        let oracle = Connection::open(&path).unwrap();
        oracle
            .execute_batch(
                "CREATE TABLE event(id INTEGER PRIMARY KEY); INSERT INTO event VALUES(1)",
            )
            .unwrap();
        let db = block_on(Database::open(&path)).unwrap();
        let (report, observed) = std::sync::mpsc::channel();
        let receipt = block_on(db.write(move |conn| {
            diesel::sql_query("INSERT INTO event VALUES(2)").execute(conn)?;
            let conflict = if full_rollback {
                "INSERT OR ROLLBACK INTO event VALUES(1)"
            } else {
                "INSERT OR ABORT INTO event VALUES(1)"
            };
            let first = diesel::sql_query(conflict).execute(conn);
            let nested = conn.transaction::<(), Error, _>(|_| Err(Error::RollbackTransaction));
            report.send((first.is_err(), nested.is_err())).unwrap();
            diesel::sql_query("INSERT INTO event VALUES(3)").execute(conn)
        }));
        assert_eq!(observed.recv().unwrap(), (true, true));
        assert_eq!(receipt.is_err(), full_rollback);
        let rows: String = oracle
            .query_row(
                "SELECT group_concat(id, ',' ORDER BY id) FROM event",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, if full_rollback { "1" } else { "1,2,3" });
    }
}
