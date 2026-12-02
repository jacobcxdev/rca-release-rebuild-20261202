//! Checks typed reads and observed writes against a separate read-only connection.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use diesel::prelude::*;
use rca_sqlite::{Database, Observation, QueryState, by_key};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

diesel::table! {
    main.docs (id) {
        id -> BigInt,
        body -> Binary,
        #[sql_name = "score points"]
        score -> BigInt,
    }
}

fn saved_body(oracle: &Connection, id: i64) -> Option<Vec<u8>> {
    oracle
        .query_row("SELECT body FROM main.docs WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .optional()
        .unwrap()
}

async fn next_body(query: &mut Observation<Option<Vec<u8>>>) -> Arc<Option<Vec<u8>>> {
    let Some(QueryState::Ready(value)) = query.next().await else {
        panic!("expected a committed body");
    };
    value
}

async fn check_reader(managed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("typed-bytes.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            r#"PRAGMA journal_mode=WAL;
               CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB NOT NULL, "score points" INTEGER NOT NULL);
               INSERT INTO docs VALUES(7, X'00FF804100FF', 8000000008), (8, X'', -5);"#,
        )
        .unwrap();
    let oracle = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let db = if managed {
        Database::builder(&path).track_keyed_updates().open().await
    } else {
        Database::open(&path).await
    }
    .unwrap();

    let mut query = db.observe(by_key(docs::body, 7)).await.unwrap();
    let initial = next_body(&mut query).await;
    let expected = saved_body(&oracle, 7);
    assert_eq!(
        expected.as_deref(),
        Some([0, 255, 128, 65, 0, 255].as_slice())
    );
    assert_eq!(initial.as_ref(), &expected);
    let score: Option<i64> = db.read(by_key(docs::score, 7)).await.unwrap();
    assert_eq!(score, Some(8_000_000_008));

    let empty = db.read(by_key(docs::body, 8)).await.unwrap();
    assert_eq!(empty, Some(Vec::new()));
    assert_eq!(empty, saved_body(&oracle, 8));
    assert_eq!(db.read(by_key(docs::body, 99)).await.unwrap(), None);

    // These ordinary writer callbacks do not promise a single-row change.
    let count = db
        .write(|conn| {
            diesel::update(docs::table.find(7_i64))
                .set(docs::body.eq(vec![128_u8, 0, 255]))
                .execute(conn)
        })
        .await
        .unwrap();
    assert_eq!(count, 1);
    let replacement = next_body(&mut query).await;
    assert_eq!(replacement.as_deref(), Some([128, 0, 255].as_slice()));
    assert_eq!(replacement.as_ref(), &saved_body(&oracle, 7));

    let count = db
        .write(|conn| diesel::delete(docs::table.find(7_i64)).execute(conn))
        .await
        .unwrap();
    assert_eq!(count, 1);
    let missing = next_body(&mut query).await;
    assert!(missing.is_none());
    assert_eq!(missing.as_ref(), &saved_body(&oracle, 7));
    assert_eq!(initial.as_ref(), &expected);
    db.close().await.unwrap();
}

#[test]
fn custom_connection_setup_keeps_its_read_callback() {
    use diesel::sqlite::{AuthorizerContext, AuthorizerDecision};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("configured.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB); INSERT INTO docs VALUES(7, X'FE');")
        .unwrap();
    let seen = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&seen);
    futures_executor::block_on(async {
        let db = Database::builder(&path)
            .track_keyed_updates()
            .configure_connections(move |conn| {
                let flag = Arc::clone(&flag);
                conn.on_authorize(move |event| {
                    if matches!(event, AuthorizerContext::Read(read) if read.table == Some("docs"))
                    {
                        flag.store(true, Ordering::Relaxed);
                    }
                    AuthorizerDecision::Allow
                });
                Ok::<_, diesel::result::Error>(())
            })
            .open()
            .await
            .unwrap();
        seen.store(false, Ordering::Relaxed);
        assert_eq!(
            db.read(by_key(docs::body, 7)).await.unwrap(),
            Some(vec![254])
        );
        assert!(
            seen.load(Ordering::Relaxed),
            "read did not use the application's callback"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn typed_values_follow_commits_with_or_without_a_reader_policy() {
    run_bounded(|| async {
        check_reader(false).await;
        check_reader(true).await;
    });
}

#[test]
fn an_absent_key_publishes_the_row_inserted_after_a_disjoint_update() {
    run_bounded(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new-row.sqlite");
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "PRAGMA journal_mode=WAL; CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB NOT NULL);
                 INSERT INTO docs VALUES(1, X'01')",
            )
            .unwrap();
        let oracle = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let db = Database::builder(&path)
            .track_keyed_updates()
            .open()
            .await
            .unwrap();
        let mut absent = db.observe(by_key(docs::body, 2)).await.unwrap();
        let mut existing = db.observe(by_key(docs::body, 1)).await.unwrap();
        assert!(next_body(&mut absent).await.is_none());
        assert_eq!(
            next_body(&mut existing).await.as_deref(),
            Some([1].as_slice())
        );
        let update = diesel::update(docs::table.find(1_i64)).set(docs::body.eq(vec![9_u8]));
        assert_eq!(db.execute_statement(update).await.unwrap(), 1);
        assert_eq!(
            next_body(&mut existing).await.as_deref(),
            Some([9].as_slice())
        );
        assert!(matches!(absent.snapshot(), QueryState::Ready(v) if v.is_none()));

        let inserted = db
            .write(|conn| {
                diesel::insert_into(docs::table)
                    .values((docs::id.eq(2_i64), docs::body.eq(vec![0_u8, 255])))
                    .execute(conn)
            })
            .await
            .unwrap();
        assert_eq!(inserted, 1);
        let expected = saved_body(&oracle, 2);
        assert_eq!(expected.as_deref(), Some([0, 255].as_slice()));
        assert_eq!(next_body(&mut absent).await.as_ref(), &expected);
        db.close().await.unwrap();
    });
}

#[test]
fn a_temp_view_and_its_main_table_keep_separate_keyed_results() {
    diesel::table! {
        #[sql_name = "my\"docs"]
        main.physical (id) {
            #[sql_name = "i\"d"]
            id -> BigInt,
            #[sql_name = "bo\"dy"]
            body -> Text,
        }
    }
    diesel::table! {
        #[sql_name = "my\"docs"]
        visible (id) {
            #[sql_name = "i\"d"]
            id -> BigInt,
            #[sql_name = "bo\"dy"]
            body -> Text,
        }
    }

    fn assert_text(state: QueryState<Option<String>>, expected: &str) {
        let QueryState::Ready(value) = state else {
            panic!("expected a committed text value");
        };
        assert_eq!(value.as_ref().as_deref(), Some(expected));
    }

    run_bounded(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shadow.sqlite");
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                r#"CREATE TABLE "my""docs"("i""d" INTEGER PRIMARY KEY, "bo""dy" TEXT NOT NULL);
                   INSERT INTO "my""docs" VALUES (7,'seven'),(8,'eight');"#,
            )
            .unwrap();
        let db = Database::builder(&path)
            .track_keyed_updates()
            .reader_temp_schema(
                r#"CREATE TEMP VIEW "my""docs"("i""d","bo""dy") AS
                   SELECT 7,"bo""dy" FROM main."my""docs" WHERE "i""d"=8;"#,
            )
            .open()
            .await
            .unwrap();

        let mut main = db.observe(by_key(physical::body, 7)).await.unwrap();
        let mut view = db.observe(by_key(visible::body, 7)).await.unwrap();
        assert_text(main.next().await.unwrap(), "seven");
        assert_text(view.next().await.unwrap(), "eight");

        // Key 8 in main supplies key 7 in the reader's view.
        let update =
            diesel::update(physical::table.find(8_i64)).set(physical::body.eq("new-eight"));
        assert_eq!(db.execute_statement(update).await.unwrap(), 1);
        assert_text(view.next().await.unwrap(), "new-eight");
        assert_text(main.snapshot(), "seven");
        db.close().await.unwrap();
    });
}

fn run_bounded<F: Future<Output = ()>>(run: impl FnOnce() -> F + Send + 'static) {
    let (done, wait) = mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        futures_executor::block_on(run());
        let _ = done.send(());
    });
    match wait.recv_timeout(Duration::from_secs(10)) {
        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("typed key observation stalled"),
    }
}
