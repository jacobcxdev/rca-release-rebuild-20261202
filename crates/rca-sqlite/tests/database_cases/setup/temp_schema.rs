//! Checks connection-local views and triggers across managed and independent writes.

use std::{path::Path, sync::Arc};

use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Integer, Nullable, Text},
    sqlite::SqliteFunctionBehavior,
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, QueryState, ReadResult, Request, WriteError};
use rusqlite::Connection;

diesel::table! {
    temp.reminder_status(reminder_id) {
        reminder_id -> Integer,
        list_id -> Integer,
        touched -> Integer,
    }
}

#[derive(Debug, PartialEq, Eq, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = reminder_status)]
struct Status {
    list_id: i32,
    reminder_id: i32,
    touched: i32,
}

#[derive(PartialEq, Eq, Hash)]
struct Statuses;

impl Request for Statuses {
    type Output = Vec<Status>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        Ok(reminder_status::table
            .select(Status::as_select())
            .order(reminder_status::reminder_id)
            .load(conn)?)
    }
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn touch_time() -> Integer;
}

const READER_SCHEMA: &str = "
    DROP VIEW IF EXISTS temp.reminder_status;
    CREATE TEMP VIEW reminder_status AS
      SELECT r.id AS reminder_id, l.id AS list_id, r.touched AS touched
        FROM main.reminders AS r JOIN main.lists AS l ON l.id=r.list_id;";

const WRITER_SCHEMA: &str = "
    CREATE TEMP VIEW IF NOT EXISTS edit_reminders AS SELECT id,list_id FROM main.reminders;
    CREATE TEMP TRIGGER move_reminder INSTEAD OF UPDATE OF list_id ON temp.edit_reminders BEGIN
      UPDATE reminders SET list_id=NEW.list_id WHERE id=OLD.id;
    END;
    CREATE TEMP TRIGGER before_move BEFORE UPDATE OF list_id ON main.reminders
      WHEN OLD.list_id IS NOT NEW.list_id BEGIN
      INSERT INTO moves VALUES ('before',OLD.id,OLD.list_id,NEW.list_id,OLD.touched);
    END;
    CREATE TEMP TRIGGER after_move AFTER UPDATE OF list_id ON main.reminders
      WHEN OLD.list_id IS NOT NEW.list_id BEGIN
      UPDATE reminders SET touched=touch_time() WHERE id=NEW.id;
      INSERT INTO moves SELECT 'after',NEW.id,OLD.list_id,NEW.list_id,touched
        FROM reminders WHERE id=NEW.id;
    END;";

fn open(path: &Path, stamp: i32, first: bool) -> Database {
    let mut builder = Database::builder(path)
        .configure_connections(move |conn| {
            conn.batch_execute("PRAGMA recursive_triggers=ON")?;
            touch_time_utils::register_impl_with_behavior(
                conn,
                SqliteFunctionBehavior::INNOCUOUS,
                move || stamp,
            )
        })
        .reader_temp_schema(READER_SCHEMA)
        .writer_temp_schema(WRITER_SCHEMA);
    if first {
        builder = builder.create_if_missing(true).migrate(|conn| {
            conn.batch_execute(
                "CREATE TABLE lists(id INTEGER PRIMARY KEY);
                 CREATE TABLE reminders(id INTEGER PRIMARY KEY, rowid INTEGER NOT NULL,
                    list_id INTEGER NOT NULL REFERENCES lists(id), touched INTEGER NOT NULL,
                    note TEXT) WITHOUT ROWID;
                 CREATE TABLE moves(phase TEXT, reminder INTEGER, old_list INTEGER,
                                    new_list INTEGER, stamp INTEGER);
                 INSERT INTO lists VALUES(7),(9);
                 INSERT INTO reminders VALUES(41,42,7,touch_time()-1,NULL),(52,42,7,12,NULL);",
            )
        });
    }
    block_on(builder.open()).unwrap()
}

fn ready(state: QueryState<Vec<Status>>) -> Arc<Vec<Status>> {
    let QueryState::Ready(rows) = state else {
        panic!("expected the joined TEMP view: {state:?}")
    };
    rows
}

fn expected(list_id: i32, touched: i32) -> [Status; 2] {
    [
        Status {
            list_id,
            reminder_id: 41,
            touched,
        },
        Status {
            list_id: 7,
            reminder_id: 52,
            touched: 12,
        },
    ]
}

type Move = (String, i32, i32, i32, i32);

fn moves(oracle: &Connection) -> Vec<Move> {
    oracle
        .prepare("SELECT phase,reminder,old_list,new_list,stamp FROM main.moves ORDER BY rowid")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn local_views_follow_every_commit_but_local_triggers_apply_only_on_their_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reminders.sqlite");
    let mut audit = Vec::new();
    let mut old_stamp = 99;
    for (first, stamp) in [(true, 100), (false, 200)] {
        let db = open(&path, stamp, first);
        let oracle = Connection::open(&path).unwrap();
        let mut live = block_on(db.observe(Statuses)).unwrap();
        let first_view = ready(block_on(live.next()).unwrap());
        assert_eq!(first_view.as_slice(), expected(7, old_stamp));
        let named = block_on(db.read_with(|conn| {
            Ok(diesel::sql_query(
                "SELECT touched,reminder_id,list_id FROM temp.reminder_status ORDER BY reminder_id",
            )
            .load::<Status>(conn)?)
        }))
        .unwrap();
        assert_eq!(named, expected(7, old_stamp));
        let missing_alias = block_on(db.read_with(|conn| {
            Ok(diesel::sql_query(
                "SELECT touched,reminder_id,list_id AS owner FROM temp.reminder_status",
            )
            .load::<Status>(conn)?)
        }))
        .unwrap_err();
        assert_eq!(missing_alias.kind(), ErrorKind::Query);
        let recursive = block_on(db.write(|conn| {
            diesel::dsl::sql::<Integer>("PRAGMA recursive_triggers").get_result::<i32>(conn)
        }))
        .unwrap();
        assert_eq!(recursive, 1);

        let moved = ready(crate::next_after(&mut live, || {
            block_on(db.write(|conn| {
                conn.batch_execute("UPDATE temp.edit_reminders SET list_id=9 WHERE id=41")
            }))
            .unwrap();
        }));
        assert_eq!(moved.as_slice(), expected(9, stamp));
        audit.extend([
            ("before".to_owned(), 41, 7, 9, old_stamp),
            ("after".to_owned(), 41, 7, 9, stamp),
        ]);
        assert_eq!(moves(&oracle), audit);

        // UPDATE OF ignores the first change; WHEN ignores the second.
        block_on(db.write(|conn| {
            conn.batch_execute(
                "UPDATE main.reminders SET note='unrelated' WHERE id=41;
             UPDATE main.reminders SET list_id=list_id WHERE id=41;",
            )
        }))
        .unwrap();
        assert_eq!(moves(&oracle), audit);

        let external = ready(crate::next_after(&mut live, || {
            assert_eq!(
                oracle
                    .execute("UPDATE main.reminders SET list_id=7 WHERE id=41", [])
                    .unwrap(),
                1
            );
        }));
        assert_eq!(external.as_slice(), expected(7, stamp));
        assert_eq!(moves(&oracle), audit);
        assert_eq!(first_view.as_slice(), expected(7, old_stamp));
        old_stamp = stamp;
        block_on(db.close()).unwrap();
    }
}

#[derive(QueryableByName)]
struct Receipt {
    #[diesel(sql_type = Nullable<Integer>)]
    generated_id: Option<i32>,
    #[diesel(sql_type = Text)]
    token: String,
}

fn saved(oracle: &Connection) -> Vec<(String, i32, i32)> {
    oracle
        .prepare("SELECT token,id,list_id FROM main.notes ORDER BY token")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn a_view_returning_row_is_not_the_identity_assigned_by_its_insert_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notes.sqlite");
    let db = block_on(
        Database::builder(&path)
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE lists(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
             CREATE TABLE notes(id INTEGER PRIMARY KEY, token TEXT NOT NULL UNIQUE,
                                list_id INTEGER NOT NULL REFERENCES lists(id));
             INSERT INTO lists VALUES(7,'Inbox');
             INSERT INTO notes VALUES(10,'seed',7);",
                )
            })
            .writer_temp_schema(
                "CREATE TEMP VIEW drafts AS SELECT n.id AS generated_id,n.token,l.name AS list_name
               FROM main.notes n JOIN main.lists l ON n.list_id=l.id;
             CREATE TEMP TRIGGER insert_draft INSTEAD OF INSERT ON temp.drafts BEGIN
               INSERT INTO notes(token,list_id) VALUES(NEW.token,
                 (SELECT id FROM lists WHERE name=NEW.list_name));
             END;
             CREATE TEMP TRIGGER delete_draft INSTEAD OF DELETE ON temp.drafts BEGIN
               DELETE FROM notes WHERE id=OLD.generated_id;
             END;",
            )
            .open(),
    )
    .unwrap();
    let oracle = Connection::open(&path).unwrap();
    let returned = block_on(db.write(|conn| {
        diesel::sql_query(
            "INSERT INTO temp.drafts(token,list_name) VALUES('made','Inbox')
                           RETURNING generated_id,token",
        )
        .get_result::<Receipt>(conn)
    }))
    .unwrap();
    assert_eq!(returned.generated_id, None);
    let assigned: i32 = oracle
        .query_row(
            "SELECT id FROM main.notes WHERE token=?",
            [&returned.token],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(returned.token, "made");
    assert_eq!(assigned, 11);

    let failed = block_on(db.write(|conn| {
        conn.batch_execute(
            "INSERT INTO temp.drafts(token,list_name) VALUES('rolled back','Inbox');
         INSERT INTO temp.drafts(token,list_name) VALUES('missing','Absent');",
        )
    }))
    .unwrap_err();
    assert!(matches!(
        failed,
        WriteError::Rejected(diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::NotNullViolation,
            _
        ))
    ));
    assert_eq!(
        saved(&oracle),
        [("made".to_owned(), 11, 7), ("seed".to_owned(), 10, 7)]
    );

    block_on(db.write(move |conn| {
        diesel::sql_query("DELETE FROM temp.drafts WHERE generated_id=?")
            .bind::<Integer, _>(assigned)
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(saved(&oracle), [("seed".to_owned(), 10, 7)]);
    block_on(db.close()).unwrap();
}
