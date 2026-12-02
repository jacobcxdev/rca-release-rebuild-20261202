//! Exercises targeted patches, deliberate replacement, and deletion of related records.

use diesel::{prelude::*, result::Error as DieselError};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection as Oracle;

diesel::table! {
    tickets(id) {
        id -> Integer,
        title -> Text,
        progress -> Integer,
        note -> Nullable<Text>,
    }
}

#[derive(Queryable, AsChangeset)]
#[diesel(table_name = tickets, treat_none_as_null = true)]
struct Ticket {
    id: i32,
    title: String,
    progress: i32,
    note: Option<String>,
}

#[derive(AsChangeset)]
#[diesel(table_name = tickets)]
struct Status {
    progress: i32,
    #[diesel(treat_none_as_null = true)]
    note: Option<String>,
}

#[derive(AsChangeset)]
#[diesel(table_name = tickets)]
struct Edit {
    #[diesel(embed)]
    status: Status,
}

fn fixture() -> (tempfile::TempDir, Database, Oracle) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tickets.sqlite");
    let oracle = Oracle::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE tickets(id INTEGER PRIMARY KEY, title TEXT NOT NULL,
                              progress INTEGER NOT NULL, note TEXT);
         CREATE TABLE attachments(id INTEGER PRIMARY KEY, ticket INTEGER NOT NULL
           REFERENCES tickets(id) ON DELETE CASCADE, body TEXT NOT NULL);
         CREATE TABLE saved_links(id INTEGER PRIMARY KEY, ticket INTEGER
           REFERENCES tickets(id) ON DELETE SET NULL, body TEXT NOT NULL);
         CREATE TRIGGER keep_identity BEFORE UPDATE OF id ON tickets BEGIN
           SELECT RAISE(ABORT, 'primary key was assigned');
         END;
         INSERT INTO tickets VALUES (11,'Loaded',1,'Draft'),(22,'Other',0,'Keep');
         INSERT INTO attachments VALUES (101,11,'first file'),(102,22,'second file');
         INSERT INTO saved_links VALUES (201,11,'first link'),(202,22,'second link');",
        )
        .unwrap();
    (dir, block_on(Database::open(path)).unwrap(), oracle)
}

fn parents(oracle: &Oracle) -> Vec<(i32, String, i32, Option<String>)> {
    oracle
        .prepare("SELECT id,title,progress,note FROM tickets ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn children(oracle: &Oracle) -> Vec<(i32, Option<i32>, String)> {
    oracle
        .prepare(
            "SELECT id,ticket,body FROM attachments UNION ALL
         SELECT id,ticket,body FROM saved_links ORDER BY id",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn targeted_edits_preserve_concurrent_fields_and_deletes_apply_each_child_policy() {
    let (_dir, db, oracle) = fixture();
    let mut loaded =
        block_on(db.read_with(|conn| Ok(tickets::table.find(11).first::<Ticket>(conn)?))).unwrap();
    oracle
        .execute("UPDATE tickets SET title='Independent' WHERE id=11", [])
        .unwrap();
    let id = loaded.id;
    block_on(db.write(move |conn| {
        diesel::update(tickets::table.find(id))
            .set(Edit {
                status: Status {
                    progress: 40,
                    note: None,
                },
            })
            .execute(conn)
    }))
    .unwrap();
    let sibling = (22, "Other".to_owned(), 0, Some("Keep".to_owned()));
    assert_eq!(
        parents(&oracle),
        [(11, "Independent".into(), 40, None), sibling.clone()]
    );

    // The rightmost assignment wins; both expressions read the old progress.
    let repeated = block_on(db.write(move |conn| {
        diesel::update(tickets::table.find(id))
            .set((
                tickets::progress.eq(tickets::progress + 10),
                tickets::progress.eq(tickets::progress + 3),
            ))
            .returning(tickets::progress)
            .get_result::<i32>(conn)
    }))
    .unwrap();
    assert_eq!(repeated, 43);
    assert_eq!(parents(&oracle)[0].2, repeated);

    // Deliberately replace every editable field from the old snapshot.
    // Assigning even the unchanged primary key would fire keep_identity.
    loaded.progress = 100;
    block_on(db.write(move |conn| {
        diesel::update(tickets::table.find(id))
            .set(loaded)
            .execute(conn)
    }))
    .unwrap();
    let replaced = parents(&oracle);
    assert_eq!(
        replaced,
        [
            (11, "Loaded".into(), 100, Some("Draft".into())),
            sibling.clone()
        ]
    );

    let original = children(&oracle);
    assert_eq!(
        original,
        [
            (101, Some(11), "first file".into()),
            (102, Some(22), "second file".into()),
            (201, Some(11), "first link".into()),
            (202, Some(22), "second link".into()),
        ]
    );
    let remove_finished = |conn: &mut SqliteConnection| {
        diesel::delete(tickets::table.filter(tickets::progress.eq(100))).execute(conn)
    };
    let rejected = block_on(db.write(move |conn| {
        assert_eq!(remove_finished(conn)?, 1);
        Err::<(), _>(DieselError::RollbackTransaction)
    }));
    assert!(matches!(
        rejected,
        Err(WriteError::Rejected(DieselError::RollbackTransaction))
    ));
    assert_eq!(parents(&oracle), replaced);
    assert_eq!(children(&oracle), original);

    assert_eq!(block_on(db.write(remove_finished)).unwrap(), 1);
    assert_eq!(parents(&oracle), [sibling]);
    assert_eq!(
        children(&oracle),
        [
            (102, Some(22), "second file".into()),
            (201, None, "first link".into()),
            (202, Some(22), "second link".into()),
        ]
    );
    assert_eq!(
        block_on(db.write(|conn| diesel::delete(tickets::table).execute(conn))).unwrap(),
        1
    );
    assert_eq!(parents(&oracle).first(), None);
    assert_eq!(
        children(&oracle),
        [
            (201, None, "first link".into()),
            (202, None, "second link".into())
        ]
    );
    block_on(db.close()).unwrap();
}
