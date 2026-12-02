//! Challenges URI handling, file roles, and trusted setup.

use std::{
    error::Error as _,
    io,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use diesel::{
    connection::SimpleConnection,
    sqlite::{AuthorizerContext, AuthorizerDecision, SqliteConnection, SqliteLimit},
};

use crate::{ErrorKind, Operation};

fn open(
    path: &Path,
    create: bool,
    setup: Option<&super::Configure>,
    migration: Option<super::Migration>,
    fts5: bool,
) -> Result<(SqliteConnection, SqliteConnection), crate::Error> {
    super::open(
        path,
        create,
        setup,
        migration,
        fts5,
        &super::TempSchema::default(),
        |_| {},
    )
}

#[test]
fn invalid_names_neither_create_anonymous_databases_nor_truncate_at_nul() {
    let dir = tempfile::tempdir().unwrap();
    let embedded_nul = dir.path().join("existing.sqlite\0different.sqlite");
    for path in [Path::new(""), Path::new(":memory:"), embedded_nul.as_path()] {
        let Err(error) = open(path, true, None, None, false) else {
            panic!("an invalid name must not select another database");
        };
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Open, ErrorKind::Open)
        );
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn relative_paths_fail_when_the_current_directory_was_removed() {
    const CHILD: &str = "RCA_SQLITE_TEST_REMOVED_CWD";
    if std::env::var_os(CHILD).is_none() {
        // Changing the working directory in this process would affect other tests.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "connection::tests::relative_paths_fail_when_the_current_directory_was_removed",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(
            status.success(),
            "invalid working directory test failed: {status}"
        );
        return;
    }
    let original = std::env::current_dir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    dir.close().unwrap();
    let result = super::file_uri(Path::new("relative.sqlite"));
    std::env::set_current_dir(original).unwrap();
    let error = result.expect_err("a relative path has no usable base");
    assert_eq!(error.operation(), Operation::Open);
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .kind(),
        io::ErrorKind::NotFound
    );
}

#[cfg(unix)]
#[test]
fn removing_the_file_name_between_opens_never_creates_a_replacement_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("moving.sqlite");
    let relocated = dir.path().join("relocated.sqlite");
    let from = path.clone();
    let to = relocated.clone();
    let setup = move |_: &mut SqliteConnection| {
        std::fs::rename(&from, &to)?;
        Ok(())
    };
    let Err(error) = open(&path, true, Some(&setup), None, false) else {
        panic!("the missing read-only file must not be replaced");
    };
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Open, ErrorKind::Open)
    );
    assert!(
        error
            .source()
            .unwrap()
            .is::<diesel::result::ConnectionError>()
    );
    assert!(!path.exists());
    assert!(relocated.is_file());
}

#[test]
fn invalid_existing_database_is_not_replaced_during_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("damaged.sqlite");
    let original = [0xa5; 4096];
    std::fs::write(&path, original).unwrap();
    let Err(error) = open(&path, false, None, None, false) else {
        panic!("unrecognised data cannot be published as a database");
    };
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Configure, ErrorKind::Configuration)
    );
    assert!(error.source().unwrap().is::<diesel::result::Error>());
    assert_eq!(std::fs::read(path).unwrap(), original);
}

#[cfg(windows)]
#[test]
fn windows_disk_paths_support_unicode_and_verbatim_spelling() {
    let expected = "file://localhost/C:/%C3%89t%C3%A9%20%CE%A9/r%C3%A9sum%C3%A9.sqlite";
    for path in [r"C:\Été Ω\résumé.sqlite", r"\\?\C:\Été Ω\résumé.sqlite"] {
        assert_eq!(super::file_uri(Path::new(path)).unwrap(), expected);
    }

    let dir = tempfile::tempdir().unwrap();
    let canonical = dir.path().canonicalize().unwrap();
    let path = canonical.join("résumé #1.sqlite");
    let (mut writer, _reader) = open(&path, true, None, None, false).unwrap();
    writer
        .batch_execute("CREATE TABLE items(id); INSERT INTO items VALUES(17)")
        .unwrap();
    let oracle = rusqlite::Connection::open_with_flags(
        dir.path().join("résumé #1.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(
        oracle
            .query_row("SELECT id FROM items", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        17
    );
}

#[cfg(windows)]
#[test]
fn windows_unc_device_and_unpaired_surrogates_are_not_local_utf8_files() {
    use std::{ffi::OsString, os::windows::ffi::OsStringExt};
    let mut wide: Vec<u16> = r"C:\bad-".encode_utf16().collect();
    wide.push(0xd800);
    let bad = OsString::from_wide(&wide);
    for path in [
        Path::new(r"\\server\share\file.sqlite"),
        Path::new(r"\\?\UNC\server\share\file.sqlite"),
        Path::new(r"\\.\PhysicalDrive0"),
        Path::new(&bad),
    ] {
        // Test the conversion itself: no network or device should be opened.
        let error = super::file_uri(path).unwrap_err();
        assert_eq!(error.operation(), Operation::Open);
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[cfg(unix)]
#[test]
fn a_readonly_fallback_is_not_accepted_as_the_writer() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("readonly.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle
        .execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE preserved(id)")
        .unwrap();
    drop(oracle);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
    // Privileged users and some filesystems can still write mode-444 files;
    // no denied-writer claim can be tested in that environment.
    if fs::OpenOptions::new().write(true).open(&path).is_ok() {
        return;
    }
    let Err(error) = open(&path, false, None, None, false) else {
        panic!("SQLite's read-only fallback was wrongly published as writable");
    };
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Open, ErrorKind::Open)
    );
    let oracle =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let exists: bool = oracle
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='preserved')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(exists);
}

#[test]
fn file_roles_do_not_depend_on_query_only_or_path_metacharacters() {
    let dir = tempfile::tempdir().unwrap();
    // These characters must survive as part of the filename rather than
    // being interpreted as a fragment or a new URI escape.
    let path = dir.path().join("lists#%2F.sqlite");
    let (mut writer, mut reader) = open(&path, true, None, None, true).unwrap();
    writer
        .batch_execute("CREATE TABLE events(id INTEGER); INSERT INTO events VALUES (1)")
        .unwrap();
    reader.batch_execute("PRAGMA query_only = OFF").unwrap();
    let failure = reader.batch_execute("INSERT INTO events VALUES (2)");
    assert!(
        failure.is_err(),
        "a read-only file must still reject the write"
    );
    let oracle =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let rows: i64 = oracle
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    assert!(!dir.path().join("lists").exists());
}

#[test]
fn rejected_setup_does_not_publish_a_weaker_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("weakened.sqlite");
    let setup = |conn: &mut diesel::SqliteConnection| {
        conn.batch_execute("PRAGMA foreign_keys = OFF")?;
        Ok(())
    };
    let Err(failure) = open(&path, true, Some(&setup), None, false) else {
        panic!("opening must verify settings after the application's callback");
    };
    assert_eq!(failure.kind(), ErrorKind::Configuration);
}

#[test]
fn setup_cannot_weaken_file_scope_durability_or_either_connection_role() {
    for (sql, reader_only) in [
        ("PRAGMA journal_mode = DELETE", false),
        ("PRAGMA synchronous = NORMAL", false),
        ("PRAGMA query_only = ON", false),
        ("PRAGMA query_only = OFF", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let calls = AtomicUsize::new(0);
        let setup = move |conn: &mut SqliteConnection| {
            if !reader_only || calls.fetch_add(1, Ordering::Relaxed) == 1 {
                conn.batch_execute(sql)?;
            }
            Ok(())
        };
        let Err(error) = open(
            &dir.path().join("settings.sqlite"),
            true,
            Some(&setup),
            None,
            false,
        ) else {
            panic!("published an owner after weakening {sql}");
        };
        assert_eq!(error.kind(), ErrorKind::Configuration);
    }
    let dir = tempfile::tempdir().unwrap();
    let setup = |conn: &mut SqliteConnection| {
        conn.set_limit(SqliteLimit::Attached, 1)?;
        Ok(())
    };
    let Err(error) = open(
        &dir.path().join("scope.sqlite"),
        true,
        Some(&setup),
        None,
        false,
    ) else {
        panic!("published an owner that permits ATTACH");
    };
    assert_eq!(error.kind(), ErrorKind::Configuration);
}

#[test]
fn sql_authorizers_cannot_mask_foreign_key_enforcement_or_a_refused_reader_setting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("policy.sqlite");
    let setup = |conn: &mut SqliteConnection| {
        conn.on_authorize(|action| match action {
            AuthorizerContext::Pragma(pragma) if pragma.name == Some("foreign_keys") => {
                AuthorizerDecision::Deny
            }
            _ => AuthorizerDecision::Allow,
        });
        Ok(())
    };
    let (mut writer, mut reader) = open(&path, true, Some(&setup), None, false).unwrap();
    writer
        .batch_execute(
            "CREATE TABLE parents(id INTEGER PRIMARY KEY);
         CREATE TABLE children(parent INTEGER REFERENCES parents(id))",
        )
        .unwrap();
    assert!(matches!(
        writer
            .batch_execute("INSERT INTO children VALUES(1)")
            .unwrap_err(),
        diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::ForeignKeyViolation,
            _
        )
    ));

    reader.on_authorize(|action| match action {
        AuthorizerContext::Pragma(pragma)
            if pragma.name == Some("query_only") && pragma.argument.is_some() =>
        {
            AuthorizerDecision::Deny
        }
        _ => AuthorizerDecision::Allow,
    });
    let error = super::configure(&mut reader, false, None, false).unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Configure, ErrorKind::Configuration)
    );
    assert!(error.source().unwrap().is::<diesel::result::Error>());
}

#[test]
fn setup_errors_and_rejected_capability_checks_keep_their_sources() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("configuration.sqlite");
    let setup = |_: &mut SqliteConnection| {
        Err(Box::new(io::Error::from(io::ErrorKind::Unsupported)) as super::BoxError)
    };
    let Err(error) = open(&path, true, Some(&setup), None, false) else {
        panic!("a rejected setup must not publish the owner");
    };
    assert_eq!(error.operation(), Operation::Configure);
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .kind(),
        io::ErrorKind::Unsupported
    );

    for denied in [
        "journal_mode",
        "synchronous",
        "query_only",
        "fts5_source_id",
    ] {
        let setup = move |conn: &mut SqliteConnection| {
            conn.on_authorize(move |action| match action {
                AuthorizerContext::Pragma(pragma) if pragma.name == Some(denied) => {
                    AuthorizerDecision::Deny
                }
                AuthorizerContext::Function(function) if function.function == Some(denied) => {
                    AuthorizerDecision::Deny
                }
                _ => AuthorizerDecision::Allow,
            });
            Ok(())
        };
        let Err(error) = open(&path, false, Some(&setup), None, true) else {
            panic!("the owner was published without verifying {denied}");
        };
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Configure, ErrorKind::Configuration)
        );
        assert!(error.source().unwrap().is::<diesel::result::Error>());
    }
}

#[test]
fn writer_policy_is_rechecked_after_either_kind_of_setup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writer-policy.sqlite");
    let oracle = rusqlite::Connection::open(&path).unwrap();
    oracle.execute_batch("CREATE TABLE marker(value)").unwrap();
    for migrate in [true, false] {
        let mut temp = super::TempSchema::default();
        let migration: Option<super::Migration> = if migrate {
            Some(Box::new(|conn| {
                conn.batch_execute("INSERT INTO marker VALUES(21); PRAGMA query_only=ON")?;
                Ok(())
            }))
        } else {
            temp.writer = "CREATE TEMP TABLE boot(value); PRAGMA query_only=ON".into();
            None
        };
        let Err(error) = super::open(&path, false, None, migration, false, &temp, |_| {}) else {
            panic!("a writer left read-only by setup must not be published");
        };
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Configure, ErrorKind::Configuration)
        );
        assert!(error.source().unwrap().is::<io::Error>());
    }
    // The migration committed before the policy check. A clean writer can adopt that file.
    let (mut writer, _) = open(&path, false, None, None, false).unwrap();
    writer
        .batch_execute("UPDATE marker SET value=value+1")
        .unwrap();
    assert_eq!(
        oracle
            .query_row("SELECT value FROM marker", [], |row| row.get::<_, i32>(0))
            .unwrap(),
        22
    );
}

#[test]
fn reader_temp_setup_requires_both_permission_changes_and_verifies_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader-policy.sqlite");
    let temp = super::TempSchema {
        reader: "CREATE TEMP TABLE boot(value)".into(),
        ..Default::default()
    };
    for (setting, decision) in [
        ("OFF", AuthorizerDecision::Deny),
        ("ON", AuthorizerDecision::Deny),
        // SQLite accepts the PRAGMA but leaves TEMP writable. Opening must still fail.
        ("ON", AuthorizerDecision::Ignore),
    ] {
        let policy = move |conn: &mut SqliteConnection| {
            conn.on_authorize(move |action| match action {
                AuthorizerContext::Pragma(p)
                    if p.name == Some("query_only") && p.argument == Some(setting) =>
                {
                    decision
                }
                _ => AuthorizerDecision::Allow,
            });
            Ok(())
        };
        let Err(error) = super::open(&path, true, Some(&policy), None, false, &temp, |_| {}) else {
            panic!("published a reader despite {decision:?} for query_only = {setting}");
        };
        assert_eq!(
            (error.operation(), error.kind()),
            (Operation::Configure, ErrorKind::Configuration)
        );
        let cause = error.source().unwrap();
        if decision == AuthorizerDecision::Ignore {
            assert!(cause.is::<io::Error>());
        } else {
            assert!(cause.is::<diesel::result::Error>());
        }
    }
    let (_, mut reader) = super::open(&path, false, None, None, false, &temp, |_| {}).unwrap();
    reader.batch_execute("SELECT value FROM temp.boot").unwrap();
    assert!(
        reader
            .batch_execute("INSERT INTO temp.boot VALUES(1)")
            .is_err()
    );
}

#[test]
fn migration_failure_preserves_the_original_cause_and_any_failed_rollback() {
    for (deny_begin, deny_rollback, reject) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, true, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("migration.sqlite");
        let oracle = rusqlite::Connection::open(&path).unwrap();
        oracle.execute_batch("CREATE TABLE versions(v)").unwrap();
        let setup = move |conn: &mut SqliteConnection| {
            conn.on_authorize(move |ctx| match ctx {
                AuthorizerContext::Transaction(tx)
                    if match tx.operation {
                        Some("BEGIN") => deny_begin,
                        Some("COMMIT") => !reject,
                        Some("ROLLBACK") => deny_rollback,
                        _ => false,
                    } =>
                {
                    AuthorizerDecision::Deny
                }
                _ => AuthorizerDecision::Allow,
            });
            Ok(())
        };
        let migration = Box::new(move |conn: &mut SqliteConnection| {
            assert!(
                !deny_begin,
                "rejected BEGIN must not run any migration step"
            );
            conn.batch_execute("INSERT INTO versions VALUES(1)")?;
            if reject {
                Err(Box::new(io::Error::from(io::ErrorKind::InvalidData)) as super::BoxError)
            } else {
                Ok(())
            }
        });
        let Err(error) = open(&path, false, Some(&setup), Some(migration), false) else {
            panic!("a failed migration cannot open the owner");
        };
        assert_eq!(error.operation(), Operation::Migrate);
        if deny_rollback {
            assert_eq!(error.kind(), ErrorKind::Indeterminate);
            if reject {
                assert_eq!(
                    error
                        .source()
                        .unwrap()
                        .downcast_ref::<io::Error>()
                        .unwrap()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
                assert!(
                    error
                        .rollback_error()
                        .unwrap()
                        .source()
                        .unwrap()
                        .is::<diesel::result::Error>()
                );
            } else {
                assert!(error.source().unwrap().is::<diesel::result::Error>());
                assert!(
                    error
                        .rollback_error()
                        .unwrap()
                        .is::<diesel::result::Error>()
                );
            }
        } else {
            assert_eq!(error.kind(), ErrorKind::Migration);
            assert!(error.source().unwrap().is::<diesel::result::Error>());
            assert!(error.rollback_error().is_none());
        }
        let rows: i32 = oracle
            .query_row("SELECT count(*) FROM versions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }
}
