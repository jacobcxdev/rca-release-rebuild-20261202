//! Checks file ownership, isolation, and transaction-scoped seeds on temporary databases.

use std::{path::PathBuf, sync::mpsc};

use diesel::{connection::SimpleConnection, dsl::sql, prelude::*, sql_types::Text};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadResult, WriteError};

diesel::table! {
    lists (id) { id -> Integer, title -> Text, }
}
diesel::table! {
    cards (id) { id -> Integer, parent -> Integer, label -> Nullable<Text>, }
}

fn filename(conn: &mut SqliteConnection) -> QueryResult<String> {
    sql::<Text>("SELECT file FROM pragma_database_list WHERE name='main'").get_result(conn)
}

fn fixture() -> Database {
    block_on(
        Database::temporary()
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
         CREATE TABLE cards(id INTEGER PRIMARY KEY, parent INTEGER NOT NULL REFERENCES lists,
                            label TEXT DEFAULT 'Inbox');",
                )
            })
            .open(),
    )
    .unwrap()
}

fn seed(conn: &mut SqliteConnection, title: &str, invalid: bool) -> QueryResult<()> {
    let parent: i32 = diesel::insert_into(lists::table)
        .values(lists::title.eq(title))
        .returning(lists::id)
        .get_result(conn)?;
    diesel::insert_into(cards::table)
        .values(cards::parent.eq(parent))
        .execute(conn)?;
    diesel::insert_into(cards::table)
        .values((
            cards::parent.eq(if invalid { -1 } else { parent }),
            cards::label.eq(None::<&str>),
        ))
        .execute(conn)?;
    Ok(())
}

#[test]
fn temporary_owners_isolate_ordered_seeds_and_remove_files_when_closed() {
    let first = fixture();
    let second = fixture();
    let paths: Vec<_> = [&first, &second]
        .into_iter()
        .map(|db| PathBuf::from(block_on(db.read_with(|conn| Ok(filename(conn)?))).unwrap()))
        .collect();
    assert_ne!(paths[0], paths[1]);
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(
            &paths[0].parent().unwrap().metadata().unwrap().permissions()
        ) & 0o077,
        0
    );
    assert!(matches!(
        block_on(first.write(|conn| seed(conn, "rejected", true))),
        Err(WriteError::Rejected(diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::ForeignKeyViolation,
            _
        )))
    ));
    for (db, title) in [(&first, "Work"), (&second, "Home")] {
        block_on(db.write(move |conn| seed(conn, title, false))).unwrap();
        let rows = block_on(db.read_with(|conn| -> ReadResult<_> {
            Ok((
                lists::table.order(lists::id).load::<(i32, String)>(conn)?,
                cards::table
                    .order(cards::id)
                    .load::<(i32, i32, Option<String>)>(conn)?,
            ))
        }))
        .unwrap();
        assert_eq!(rows.0, [(1, title.to_owned())]);
        assert_eq!(rows.1, [(1, 1, Some("Inbox".to_owned())), (2, 1, None)]);
    }
    let clone = first.clone();
    drop(first);
    assert!(paths[0].is_file());
    block_on(clone.close()).unwrap();
    assert!(!paths[0].parent().unwrap().exists());
    assert!(paths[1].is_file());
    block_on(second.close()).unwrap();
    assert!(!paths[1].parent().unwrap().exists());
}

#[test]
fn failed_open_removes_the_temp_directory_before_returning_the_error() {
    let (send, receive) = mpsc::channel();
    let error = block_on(
        Database::temporary()
            .migrate(move |conn| {
                let name = filename(conn)?;
                assert!(std::path::Path::new(&name).is_file());
                send.send(name).unwrap();
                Err::<(), _>(diesel::result::Error::RollbackTransaction)
            })
            .open(),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Migration);
    assert!(error.cleanup_error().is_none());
    let path = PathBuf::from(receive.try_recv().unwrap());
    assert!(!path.parent().unwrap().exists());
}

#[cfg(unix)]
#[test]
fn unusable_temp_parent_reports_the_open_error_before_running_setup() {
    use std::{error::Error as _, fs, io, process::Command};

    const CHILD: &str = "RCA_SQLITE_TEST_TEMP_PARENT";
    if std::env::var_os(CHILD).is_none() {
        // Isolate TMPDIR: other tests may create temporary databases in parallel.
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("not-a-directory");
        fs::File::create_new(&file).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "temporary::unusable_temp_parent_reports_the_open_error_before_running_setup",
            ])
            .env(CHILD, "1")
            .env("TMPDIR", &file)
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        print!("{log}");
        assert!(
            output.status.success() && log.contains("1 passed;"),
            "{log}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let error = block_on(
        Database::temporary()
            .migrate(|_| Err::<(), _>(diesel::result::Error::RollbackTransaction))
            .open(),
    )
    .unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (rca_sqlite::Operation::Open, ErrorKind::Open)
    );
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .kind(),
        io::ErrorKind::NotADirectory
    );
}

#[test]
fn close_keeps_the_file_until_an_active_reader_releases_its_connection() {
    use std::{
        future::Future,
        task::{Context, Waker},
        time::Duration,
    };
    let db = fixture();
    let (started, reading) = mpsc::channel();
    let (resume, parked) = mpsc::channel();
    let mut read = Box::pin(db.read_with(move |conn| {
        let path = PathBuf::from(filename(conn)?);
        started.send(path.clone()).unwrap();
        parked.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(path.is_file());
        Ok(())
    }));
    let mut context = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    let path = reading.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut close = Box::pin(db.close());
    assert!(close.as_mut().poll(&mut context).is_pending());
    assert!(path.is_file());
    resume.send(()).unwrap();
    block_on(read).unwrap();
    block_on(close).unwrap();
    assert!(!path.parent().unwrap().exists());
}

#[cfg(unix)]
#[test]
fn close_reports_cleanup_failure_to_every_handle_without_losing_committed_data() {
    use std::{error::Error as _, fs, io};

    let db = fixture();
    block_on(db.write(|conn| seed(conn, "Kept", false))).unwrap();
    let path = PathBuf::from(block_on(db.read_with(|conn| Ok(filename(conn)?))).unwrap());
    let directory = path.parent().unwrap();
    let rescued = tempfile::tempdir().unwrap();
    let moved = rescued.path().join("moved");
    fs::rename(directory, &moved).unwrap();
    fs::File::create_new(directory).unwrap();
    let blocker = tempfile::TempPath::try_from_path(directory).unwrap();
    let expected = fs::remove_dir_all(&blocker).unwrap_err().kind();
    for owner in [db.clone(), db] {
        let error = block_on(owner.close()).unwrap_err();
        assert_eq!(
            (error.operation(), error.kind()),
            (rca_sqlite::Operation::Close, ErrorKind::Cleanup)
        );
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            expected
        );
    }
    let saved = rusqlite::Connection::open(moved.join(path.file_name().unwrap())).unwrap();
    assert_eq!(
        saved
            .query_row("SELECT title FROM lists", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "Kept"
    );
    blocker.close().unwrap();
}

#[cfg(feature = "rca")]
mod overrides {
    use super::{Database, ReadResult, fixture, lists, seed};
    use diesel::prelude::*;
    use futures_executor::block_on;
    use rca::{DependencyDefaultPolicy, DependencyKey, DependencyValues};
    use rca_sqlite::Request;

    struct AppDatabase;
    impl DependencyKey for AppDatabase {
        type Value = Database;
    }

    struct ListTitles;
    impl Request for ListTitles {
        type Output = Vec<String>;

        fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
            Ok(lists::table
                .select(lists::title)
                .order(lists::id)
                .load(conn)?)
        }
    }

    fn list_titles(dependencies: &mut DependencyValues) -> ReadResult<Vec<String>> {
        block_on(dependencies.get_or_insert::<AppDatabase>().read(ListTitles))
    }

    #[test]
    fn the_same_feature_request_uses_each_environments_database() {
        let base = DependencyValues::for_policy(DependencyDefaultPolicy::Test);
        let work = fixture();
        let home = fixture();
        block_on(work.write(|conn| seed(conn, "Work", false))).unwrap();
        block_on(home.write(|conn| seed(conn, "Home", false))).unwrap();
        let mut left = base.overriding::<AppDatabase>(work.clone());
        let mut right = base.overriding::<AppDatabase>(home.clone());
        assert_eq!(list_titles(&mut left).unwrap(), ["Work"]);
        assert_eq!(list_titles(&mut right).unwrap(), ["Home"]);
        block_on(work.close()).unwrap();
        assert_eq!(list_titles(&mut right).unwrap(), ["Home"]);
        block_on(home.close()).unwrap();
    }

    #[test]
    #[should_panic(expected = "missing test dependency")]
    fn a_missing_override_does_not_silently_create_an_empty_database() {
        let mut missing = DependencyValues::for_policy(DependencyDefaultPolicy::Test);
        let _ = list_titles(&mut missing);
    }
}
