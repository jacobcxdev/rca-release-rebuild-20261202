//! Inserts reminder drafts without turning omitted fields into NULLs or empty batches into rows.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use diesel::{connection::InstrumentationEvent, prelude::*};
use futures_executor::block_on;
use rca_sqlite::Database;
use rusqlite::Connection as Oracle;

diesel::table! {
    reminders (id) {
        id -> Integer,
        title -> Text,
        list -> Nullable<Text>,
    }
}

#[derive(Insertable)]
#[diesel(table_name = reminders)]
struct Draft<'a> {
    title: &'a str,
    list: Option<&'a str>,
}

/// Counts completed inserts, excluding transaction and savepoint statements.
fn open_counting_inserts(path: &std::path::Path, counter: Arc<AtomicUsize>) -> Database {
    block_on(
        Database::builder(path)
            .configure_connections(move |conn| {
                let counter = Arc::clone(&counter);
                conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
                    if let InstrumentationEvent::FinishQuery {
                        query, error: None, ..
                    } = event
                        && query.to_string().starts_with("INSERT ")
                    {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                });
                Ok::<_, diesel::result::Error>(())
            })
            .open(),
    )
    .unwrap()
}

#[test]
fn draft_batches_distinguish_omission_null_and_a_default_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reminders.sqlite");
    let oracle = Oracle::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE reminders(id INTEGER PRIMARY KEY, title TEXT NOT NULL DEFAULT 'Untitled',
                                    list TEXT DEFAULT 'Inbox');",
        )
        .unwrap();
    let inserts = Arc::new(AtomicUsize::new(0));
    let db = open_counting_inserts(&path, Arc::clone(&inserts));
    let completed_inserts = || inserts.swap(0, Ordering::Relaxed);

    let empty: &[Draft<'_>] = &[];
    let count = block_on(db.write(move |conn| {
        diesel::insert_into(reminders::table)
            .values(empty)
            .execute(conn)
    }))
    .unwrap();
    assert_eq!((count, completed_inserts()), (0, 0));

    let generated = block_on(db.write(|conn| {
        diesel::insert_into(reminders::table)
            .default_values()
            .returning(reminders::id)
            .get_result::<i32>(conn)
    }))
    .unwrap();
    assert_eq!((generated, completed_inserts()), (1, 1));

    let count = block_on(db.write(|conn| {
        let drafts = [
            Draft {
                title: "Milk",
                list: None,
            },
            Draft {
                title: "Plans",
                list: Some("Work"),
            },
        ];
        diesel::insert_into(reminders::table)
            .values(drafts.as_slice())
            .execute(conn)
    }))
    .unwrap();
    assert_eq!((count, completed_inserts()), (2, 2));

    let count = block_on(db.write(|conn| {
        use reminders::{list, title};
        let rows = [
            (list.eq(None::<&str>), title.eq("Unfiled")),
            (list.eq(Some("")), title.eq("Blank list")),
        ];
        diesel::insert_into(reminders::table)
            .values(rows.as_slice())
            .execute(conn)
    }))
    .unwrap();
    assert_eq!((count, completed_inserts()), (2, 1));

    let first = block_on(db.read_with(move |conn| {
        Ok(reminders::table
            .find(generated)
            .select(reminders::title)
            .first::<String>(conn)?)
    }))
    .unwrap();
    assert_eq!(first, "Untitled");
    block_on(db.close()).unwrap();

    let rows = oracle
        .prepare("SELECT id, title, list FROM reminders ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (1, "Untitled".to_owned(), Some("Inbox".to_owned())),
            (2, "Milk".to_owned(), Some("Inbox".to_owned())),
            (3, "Plans".to_owned(), Some("Work".to_owned())),
            (4, "Unfiled".to_owned(), None),
            (5, "Blank list".to_owned(), Some(String::new())),
        ]
    );
}
