//! Opens old and new application versions against Diesel's migration ledger.

use std::{error::Error as _, fs, path::Path, sync::Barrier, thread};

use diesel::{Connection as _, RunQueryDsl, SqliteConnection, dsl::sql, sql_types::Text};
use diesel_migrations::{FileBasedMigrations, MigrationHarness};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Operation};
use rusqlite::Connection;

const INITIAL: &str = "CREATE TABLE lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
    CREATE TABLE cards(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES lists(id) ON DELETE CASCADE,
                       body TEXT NOT NULL);
    INSERT INTO lists VALUES (11, 'Garden'), (29, 'Kitchen');
    INSERT INTO cards VALUES (7, 29, 'pear'), (51, 11, 'plum'), (89, NULL, 'quince');";
const PREPARE: &str = "CREATE TABLE added(id INTEGER PRIMARY KEY);";
const REBUILD: &str = "CREATE TABLE new_lists(id INTEGER PRIMARY KEY, title TEXT NOT NULL);
    CREATE TABLE new_cards(id INTEGER PRIMARY KEY,
        parent INTEGER REFERENCES new_lists(id) ON DELETE CASCADE, body TEXT NOT NULL);
    INSERT INTO new_lists SELECT id, title FROM lists;
    INSERT INTO new_cards SELECT id, parent, body FROM cards;
    DROP TABLE cards; DROP TABLE lists;
    ALTER TABLE new_lists RENAME TO lists; ALTER TABLE new_cards RENAME TO cards;
    CREATE TRIGGER record_card AFTER INSERT ON cards BEGIN INSERT INTO added VALUES (NEW.id); END;
    CREATE UNIQUE INDEX distinct_titles ON lists(title);";

fn add_step(root: &Path, name: &str, sql: &str) {
    let step = root.join(name);
    fs::create_dir(&step).unwrap();
    fs::write(step.join("up.sql"), sql).unwrap();
}

fn open(path: &Path, root: &Path) -> Result<Database, rca_sqlite::Error> {
    block_on(
        Database::builder(path)
            .create_if_missing(true)
            .migrations(FileBasedMigrations::from_path(root).unwrap())
            .open(),
    )
}

fn versions(conn: &Connection) -> Vec<String> {
    conn.prepare("SELECT version FROM __diesel_schema_migrations ORDER BY version")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn transaction_hint_links_to_the_driver_documentation() {
    let files = tempfile::tempdir().unwrap();
    let steps = tempfile::tempdir().unwrap();
    // SQLite's trigger supplies the diagnostic text; it does not report this message itself.
    add_step(
        steps.path(),
        "001_refused",
        "CREATE TABLE cards(id INTEGER); CREATE TRIGGER deny BEFORE INSERT ON cards
         BEGIN SELECT RAISE(ABORT, 'test operation cannot run inside a transaction block'); END;
         INSERT INTO cards VALUES (1);",
    );

    let path = files.path().join("failed.sqlite");
    let error = open(&path, steps.path()).unwrap_err();
    assert_eq!(error.operation(), Operation::Migrate);
    let cause = error.source().unwrap().to_string();
    assert!(cause.ends_with(concat!(
        "test operation cannot run inside a transaction block (see ",
        "https://docs.diesel.rs/2.4.x/diesel_migrations/struct.FileBasedMigrations.html#transactions)"
    )), "{cause}");
    let oracle = Connection::open(&path).unwrap();
    let objects: i64 = oracle
        .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        objects, 0,
        "the failed first migration must leave no schema"
    );
}

fn cards(conn: &Connection) -> Vec<(i32, Option<i32>, String)> {
    conn.prepare("SELECT id, parent, body FROM cards ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn failed_populated_upgrade_retries_the_same_steps_and_matches_a_fresh_install() {
    let files = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    add_step(root.path(), "001_initial", INITIAL);
    let old = files.path().join("old.sqlite");
    // The previous application used Diesel directly, before it adopted the RCA owner.
    SqliteConnection::establish(old.to_str().unwrap())
        .unwrap()
        .run_pending_migrations(FileBasedMigrations::from_path(root.path()).unwrap())
        .unwrap();
    let oracle = Connection::open(&old).unwrap();
    assert_eq!(versions(&oracle), ["001"]);
    let expected = [
        (7, Some(29), "pear".to_owned()),
        (51, Some(11), "plum".to_owned()),
        (89, None, "quince".to_owned()),
    ];
    oracle
        .execute("INSERT INTO lists VALUES (61, 'Garden')", [])
        .unwrap();
    // Reverse directory creation order. Execution follows the version, not the directory listing.
    add_step(root.path(), "003_rebuild", REBUILD);
    add_step(root.path(), "002_prepare", PREPARE);
    let error = open(&old, root.path()).unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Migrate, ErrorKind::Migration)
    );
    assert_eq!(versions(&oracle), ["001"]);
    assert_eq!(cards(&oracle), expected);
    let rolled_back: (i32, i32) = oracle
        .query_row(
            "SELECT (SELECT count(*) FROM sqlite_schema WHERE name='added'),
                (SELECT count(*) FROM lists WHERE id=61 AND title='Garden')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(rolled_back, (0, 1));
    oracle
        .execute("UPDATE lists SET title='Orchard' WHERE id=61", [])
        .unwrap();

    let start = Barrier::new(2);
    thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                start.wait();
                block_on(open(&old, root.path()).unwrap().close()).unwrap();
            });
        }
    });
    let fresh = files.path().join("fresh.sqlite");
    for file in [&old, &fresh] {
        let db = open(file, root.path()).unwrap();
        let recorded = block_on(db.read_with(|conn| {
            Ok(
                sql::<Text>("SELECT version FROM main.__diesel_schema_migrations ORDER BY version")
                    .load::<String>(conn)?,
            )
        }))
        .unwrap();
        assert_eq!(recorded, ["001", "002", "003"]);
        block_on(db.close()).unwrap();
        let conn = Connection::open(file).unwrap();
        assert_eq!(versions(&conn), ["001", "002", "003"]);
        assert_eq!(cards(&conn), expected);
        let state: (i32, i32) = conn
            .query_row(
                "SELECT id, (SELECT count(*) FROM pragma_foreign_key_check)
             FROM lists INDEXED BY distinct_titles WHERE title='Kitchen'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, (29, 0));
        conn.execute("INSERT INTO cards VALUES (144, 11, 'green')", [])
            .unwrap();
        assert_eq!(
            conn.query_row("SELECT id FROM added", [], |r| r.get::<_, i32>(0))
                .unwrap(),
            144
        );
    }
}

#[test]
fn older_and_divergent_histories_refuse_the_file_without_running_an_upgrade() {
    let files = tempfile::tempdir().unwrap();
    let full = tempfile::tempdir().unwrap();
    add_step(full.path(), "001_initial", INITIAL);
    add_step(full.path(), "003_add", PREPARE);
    let db = files.path().join("app.sqlite");
    block_on(open(&db, full.path()).unwrap().close()).unwrap();
    let oracle = Connection::open(&db).unwrap();
    let original = cards(&oracle);
    // An older release knows only 001. A divergent release adds 002 before installed 003.
    for divergent in [false, true] {
        let candidate = tempfile::tempdir().unwrap();
        add_step(candidate.path(), "001_initial", INITIAL);
        if divergent {
            add_step(candidate.path(), "002_remove", "DELETE FROM cards");
            add_step(candidate.path(), "003_add", PREPARE);
        }
        let error = open(&db, candidate.path()).unwrap_err();
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Migrate, ErrorKind::Migration)
        );
        assert_eq!(versions(&oracle), ["001", "003"]);
        assert_eq!(cards(&oracle), original);
    }
}

#[test]
fn duplicate_versions_and_nontransactional_steps_do_not_modify_the_database() {
    let files = tempfile::tempdir().unwrap();
    for duplicate in [true, false] {
        let steps = tempfile::tempdir().unwrap();
        add_step(steps.path(), "001_create", "CREATE TABLE unexpected(id)");
        if duplicate {
            add_step(steps.path(), "001_other", "CREATE TABLE other(id)");
        } else {
            add_step(
                steps.path(),
                "002_offline",
                "INSERT INTO unexpected VALUES (1)",
            );
            fs::write(
                steps.path().join("002_offline/metadata.toml"),
                "run_in_transaction = false",
            )
            .unwrap();
        }
        let path = files.path().join(if duplicate {
            "duplicate.sqlite"
        } else {
            "offline.sqlite"
        });
        let error = open(&path, steps.path()).unwrap_err();
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Migrate, ErrorKind::Migration)
        );
        let oracle = Connection::open(path).unwrap();
        assert_eq!(
            oracle
                .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r
                    .get::<_, i32>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn unavailable_source_or_unreadable_history_never_runs_a_pending_step() {
    let files = tempfile::tempdir().unwrap();
    let root = files.path().join("migrations");
    let moved = files.path().join("offline");
    fs::create_dir(&root).unwrap();
    add_step(&root, "001_initial", INITIAL);
    let path = files.path().join("app.sqlite");
    block_on(open(&path, &root).unwrap().close()).unwrap();
    let oracle = Connection::open(&path).unwrap();
    let original = cards(&oracle);
    add_step(
        &root,
        "002_edit",
        "UPDATE cards SET body = 'migrated' WHERE id = 7",
    );

    // The directory was available when the application configured its source.
    let source = FileBasedMigrations::from_path(&root).unwrap();
    fs::rename(&root, &moved).unwrap();
    let error = block_on(Database::builder(&path).migrations(source).open()).unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Migrate, ErrorKind::Migration)
    );
    assert_eq!(
        error.source().unwrap().to_string(),
        fs::read_dir(&root).unwrap_err().to_string()
    );
    assert_eq!(versions(&oracle), ["001"]);
    assert_eq!(cards(&oracle), original);
    fs::rename(&moved, &root).unwrap();

    // A damaged history is not an empty history; do not replay the initial migration.
    oracle
        .execute_batch("ALTER TABLE __diesel_schema_migrations RENAME COLUMN version TO saved")
        .unwrap();
    let error = open(&path, &root).unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Migrate, ErrorKind::Migration)
    );
    let cause = error
        .source()
        .unwrap()
        .downcast_ref::<diesel::result::Error>()
        .unwrap();
    assert!(
        matches!(cause, diesel::result::Error::DatabaseError(_, info) if info.message().contains("version"))
    );
    assert_eq!(cards(&oracle), original);
    oracle
        .execute_batch("ALTER TABLE __diesel_schema_migrations RENAME COLUMN saved TO version")
        .unwrap();
    assert_eq!(versions(&oracle), ["001"]);
    block_on(open(&path, &root).unwrap().close()).unwrap();
    assert_eq!(versions(&oracle), ["001", "002"]);
    let mut upgraded = original;
    upgraded[0].2 = "migrated".to_owned();
    assert_eq!(cards(&oracle), upgraded);
}

#[test]
fn mixing_a_callback_with_a_named_source_is_refused_before_creating_the_file() {
    use diesel::result::Error as DieselError;

    let files = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    add_step(root.path(), "001_initial", INITIAL);
    let path = files.path().join("mixed.sqlite");
    for named_first in [false, true] {
        let builder = Database::builder(&path).create_if_missing(true);
        let source = FileBasedMigrations::from_path(root.path()).unwrap();
        let builder = if named_first {
            builder
                .migrations(source)
                .migrate(|_| Ok::<_, DieselError>(()))
        } else {
            builder
                .migrate(|_| Ok::<_, DieselError>(()))
                .migrations(source)
        };
        let error = block_on(builder.open()).unwrap_err();
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Migrate, ErrorKind::Migration)
        );
        assert!(!path.exists());
    }
}
