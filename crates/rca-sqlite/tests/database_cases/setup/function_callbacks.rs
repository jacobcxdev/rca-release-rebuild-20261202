//! Checks application-defined SQLite callbacks on real managed connections.

use std::{error::Error as _, path::Path, time::SystemTime};

use diesel::{
    connection::SimpleConnection,
    deserialize::{self, FromSql, FromSqlRow},
    dsl::sql,
    prelude::*,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{BigInt, Binary, Integer, Nullable, Text},
    sqlite::{
        Sqlite, SqliteAggregateFunction, SqliteFunctionBehavior as Flags, SqliteType, SqliteValue,
    },
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, WriteError};
use rusqlite::Connection;

#[test]
fn a_wal_callback_error_after_commit_requires_reconciliation() {
    unsafe extern "C" fn report_io_error(
        _: *mut std::ffi::c_void,
        handle: *mut libsqlite3_sys::sqlite3,
        _: *const std::ffi::c_char,
        _: std::ffi::c_int,
    ) -> std::ffi::c_int {
        // SAFETY: SQLite gives its WAL callback the live handle after commit.
        // This DML uses its own statement and no explicit transaction commands.
        // The duplicate rolls back its own statement, not the committed insert.
        let rc = unsafe {
            libsqlite3_sys::sqlite3_exec(
                handle,
                c"INSERT OR ROLLBACK INTO receipts VALUES (73)".as_ptr(),
                None,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if matches!(
            rc,
            libsqlite3_sys::SQLITE_CONSTRAINT | libsqlite3_sys::SQLITE_CONSTRAINT_PRIMARYKEY
        ) {
            libsqlite3_sys::SQLITE_IOERR
        } else {
            libsqlite3_sys::SQLITE_ABORT
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("post-commit.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE receipts(id INTEGER PRIMARY KEY)")
        .unwrap();
    let db = block_on(
        Database::builder(&path)
            .configure_connections(|conn| {
                // SAFETY: The WAL callback has static lifetime and retains no pointer.
                // It leaves RCA's commit and rollback hooks intact. The reader never writes.
                unsafe {
                    conn.with_raw_connection(|raw| {
                        libsqlite3_sys::sqlite3_wal_hook(
                            raw,
                            Some(report_io_error),
                            std::ptr::null_mut(),
                        )
                    })
                };
                Ok::<_, diesel::result::Error>(())
            })
            .open(),
    )
    .unwrap();
    let failure = block_on(db.write(|conn| conn.batch_execute("INSERT INTO receipts VALUES (73)")))
        .unwrap_err();

    let oracle =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_eq!(
        oracle
            .query_row("SELECT id FROM receipts", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        73
    );
    let WriteError::Indeterminate {
        reason: None,
        error,
    } = failure
    else {
        panic!("the row committed, but the writer reported {failure:?}");
    };
    assert_eq!(error.kind(), ErrorKind::Indeterminate);
    assert!(matches!(
        error.source().and_then(|cause| cause.downcast_ref::<diesel::result::Error>()),
        Some(diesel::result::Error::DatabaseError(_, cause)) if cause.message() == "disk I/O error"
    ));
    assert!(matches!(
        block_on(db.write(|_| Ok::<_, diesel::result::Error>(()))),
        Err(WriteError::Database(error)) if error.kind() == ErrorKind::WorkerLost
    ));
    assert_eq!(
        block_on(db.close()).unwrap_err().kind(),
        ErrorKind::WorkerLost
    );
}

diesel::table! {
    codes(id) {
        id -> Integer,
        raw -> Nullable<Text>,
    }
}

#[diesel::declare_sql_function]
extern "SQL" {
    fn uuid_bytes(value: Nullable<Text>) -> Nullable<Binary>;
    fn parity(value: Integer) -> Integer;
    fn utc_second() -> BigInt;
    #[aggregate]
    fn digit_fold(value: Nullable<Integer>, separator: Integer) -> BigInt;
}

#[derive(Debug, PartialEq, Eq, FromSqlRow)]
#[diesel(sql_type = Text)]
struct Uuid([u8; 16]);

impl FromSql<Text, Sqlite> for Uuid {
    fn from_sql(bytes: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        if bytes.value_type() != Some(SqliteType::Text) {
            return Err("UUID must be TEXT".into());
        }
        let text = <String as FromSql<Text, Sqlite>>::from_sql(bytes)?;
        if !text.split('-').map(str::len).eq([8, 4, 4, 4, 12])
            || !text.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit())
        {
            return Err("invalid UUID text".into());
        }
        Ok(Self(
            u128::from_str_radix(&text.replace('-', ""), 16)?.to_be_bytes(),
        ))
    }
}

// Diesel asks a scalar to return a serialisable value, not a Rust Result.
// Keep the callback's decision until SQLite asks for the result bytes.
#[derive(Debug)]
struct Answer(Result<Option<Uuid>, &'static str>);

impl ToSql<Nullable<Binary>, Sqlite> for Answer {
    fn to_sql<'a>(&'a self, out: &mut Output<'a, '_, Sqlite>) -> serialize::Result {
        match &self.0 {
            Ok(Some(id)) => {
                out.set_value(id.0.as_slice());
                Ok(IsNull::No)
            }
            Ok(None) => Ok(IsNull::Yes),
            Err(cause) => Err((*cause).into()),
        }
    }
}

// A fixed-width checksum of a stream of decimal digit pairs. The reserved
// digit 9 represents NULL; -1 distinguishes no callback steps from checksum 0.
#[derive(Default)]
struct DigitFold(i64);

const MODULUS: i64 = 1_000_003;

impl SqliteAggregateFunction<(Option<i32>, i32)> for DigitFold {
    type Output = i64;

    fn step(&mut self, (value, separator): (Option<i32>, i32)) {
        self.0 = (100 * self.0 + 10 * i64::from(separator) + i64::from(value.unwrap_or(9)))
            .rem_euclid(MODULUS);
    }

    fn finalize(aggregator: Option<Self>) -> i64 {
        aggregator.map_or(-1, |fold| fold.0)
    }
}

fn install(conn: &mut SqliteConnection) -> QueryResult<()> {
    uuid_bytes_utils::register_impl(conn, |id: Option<Uuid>| {
        Answer(if id.as_ref().is_some_and(|id| id.0 == [0; 16]) {
            Err("nil UUID cannot identify a row")
        } else {
            Ok(id)
        })
    })?;
    // Both functions are safe in schema expressions. Only parity is repeatable.
    parity_utils::register_impl_with_behavior(
        conn,
        Flags::INNOCUOUS | Flags::DETERMINISTIC,
        |n: i32| n % 2,
    )?;
    utc_second_utils::register_impl_with_behavior(conn, Flags::INNOCUOUS, || {
        let elapsed = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX)
    })?;
    digit_fold_utils::register_impl::<DigitFold, _, _>(conn)
}

fn open(path: &Path) -> Database {
    block_on(
        Database::builder(path)
            .configure_connections(install)
            .open(),
    )
    .unwrap()
}

#[test]
fn nullable_uuid_arguments_distinguish_bad_input_sql_null_and_callback_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uuid.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE codes(id INTEGER PRIMARY KEY, raw);
         INSERT INTO codes VALUES (1,'deadc0de-0123-4567-89ab-cdef12345678'),
         (2,'DEADC0DE-0123-4567-89AB-CDEF12345678'),(3,NULL),(4,'not-a-uuid'),
         (5,'00000000-0000-0000-0000-000000000000'),
         (6,CAST('deadc0de-0123-4567-89ab-cdef12345678' AS BLOB));",
        )
        .unwrap();
    let db = open(&path);
    let decoded = |id| {
        block_on(db.read_with(move |conn| {
            Ok(codes::table
                .find(id)
                .select(codes::raw)
                .get_result::<Option<Uuid>>(conn)?)
        }))
    };
    let callback = |id| {
        block_on(db.read_with(move |conn| {
            Ok(codes::table
                .find(id)
                .select(uuid_bytes(codes::raw))
                .get_result::<Option<Vec<u8>>>(conn)?)
        }))
    };
    let expected = 0xdead_c0de_0123_4567_89ab_cdef_1234_5678_u128.to_be_bytes();
    for id in [1, 2] {
        assert_eq!(decoded(id).unwrap(), Some(Uuid(expected)));
        assert_eq!(callback(id).unwrap(), Some(expected.to_vec()));
    }
    assert_eq!(decoded(3).unwrap(), None);
    assert_eq!(callback(3).unwrap(), None);
    for (id, reason) in [(4, "invalid UUID text"), (6, "UUID must be TEXT")] {
        // Row decoding preserves the Rust cause. At a SQLite callback boundary,
        // Diesel sends its outer decoding message to SQLite, not the Rust chain.
        for (stage, error, expected_cause) in [
            ("row", decoded(id).unwrap_err(), reason),
            (
                "function",
                callback(id).unwrap_err(),
                "Error deserializing field",
            ),
        ] {
            assert_eq!(error.kind(), ErrorKind::Query);
            let mut causes = Vec::new();
            let mut next = error.source();
            while let Some(cause) = next {
                causes.push(cause.to_string());
                next = cause.source();
            }
            assert!(
                causes.iter().any(|cause| cause.contains(expected_cause)),
                "{stage} for row {id}: {causes:?}"
            );
        }
    }
    assert_eq!(decoded(5).unwrap(), Some(Uuid([0; 16])));
    let rejected = callback(5).unwrap_err();
    assert_eq!(rejected.kind(), ErrorKind::Query);
    assert!(
        rejected
            .source()
            .unwrap()
            .to_string()
            .contains("nil UUID cannot identify a row")
    );
    assert_eq!(callback(1).unwrap(), Some(expected.to_vec()));
    block_on(db.close()).unwrap();
}

fn flags(conn: &mut SqliteConnection) -> QueryResult<Vec<(String, i32, i32)>> {
    sql::<(Text, Integer, Integer)>("SELECT name,narg,flags & ")
        .bind::<Integer, _>((Flags::DETERMINISTIC | Flags::INNOCUOUS).bits())
        .sql(" FROM pragma_function_list WHERE name IN ('uuid_bytes','parity','utc_second','digit_fold') ORDER BY name")
        .load(conn)
}

#[test]
fn expression_indexes_require_determinism_on_both_connections_after_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flags.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE codes(id INTEGER PRIMARY KEY); INSERT INTO codes VALUES(1),(2),(3)",
        )
        .unwrap();
    let expected = [
        ("digit_fold".to_owned(), 2, 0),
        (
            "parity".to_owned(),
            1,
            (Flags::INNOCUOUS | Flags::DETERMINISTIC).bits(),
        ),
        ("utc_second".to_owned(), 0, Flags::INNOCUOUS.bits()),
        ("uuid_bytes".to_owned(), 1, Flags::DETERMINISTIC.bits()),
    ];
    for _ in 0..2 {
        let db = open(&path);
        assert_eq!(block_on(db.write(flags)).unwrap(), expected);
        assert_eq!(
            block_on(db.read_with(|conn| Ok(flags(conn)?))).unwrap(),
            expected
        );
        block_on(db.write(|conn| {
            conn.batch_execute("CREATE INDEX IF NOT EXISTS by_parity ON codes(parity(id))")
        }))
        .unwrap();
        let indexed = block_on(db.read_with(|conn| {
            Ok(sql::<Integer>(
                "SELECT id FROM codes INDEXED BY by_parity WHERE parity(id)=1 ORDER BY id",
            )
            .load::<i32>(conn)?)
        }))
        .unwrap();
        assert_eq!(indexed, [1, 3]);
        let failure = block_on(
            db.write(|conn| conn.batch_execute("CREATE INDEX by_clock ON codes(utc_second())")),
        )
        .unwrap_err();
        let WriteError::Rejected(cause) = failure else {
            panic!("expected SQLite to reject the index: {failure:?}")
        };
        assert!(
            cause
                .to_string()
                .contains("non-deterministic functions prohibited in index expressions")
        );
        let before = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let now = block_on(
            db.read_with(|conn| Ok(diesel::select(utc_second()).get_result::<i64>(conn)?)),
        )
        .unwrap();
        let after = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!((before.min(after)..=before.max(after)).contains(&u64::try_from(now).unwrap()));
        block_on(db.close()).unwrap();
    }
}

diesel::table! {
    marks(id) {
        id -> Integer,
        lane -> Integer,
        priority -> Integer,
        digit -> Nullable<Integer>,
        sep -> Integer,
        keep -> Bool,
    }
}

#[test]
fn grouped_folds_receive_ordered_filtered_inputs_and_finalise_empty_input() {
    use self::marks::dsl::*;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.sqlite");
    let mut oracle = Connection::open(&path).unwrap();
    // id is not the rowid, so input storage order does not break priority ties.
    oracle
        .execute_batch("CREATE TABLE marks(id INT PRIMARY KEY, lane, priority, digit, sep, keep)")
        .unwrap();
    let mut inputs = Vec::new();
    let seed = oracle.transaction().unwrap();
    for row_id in (1_i32..=90).rev() {
        let group = match row_id {
            1..=80 => 1,
            81..=87 => 2,
            _ => 3,
        };
        let rank = row_id % 4;
        let value = (row_id % 13 != 0).then_some(row_id % 7);
        let separator = (group + row_id % 3) % 8;
        let matches_filter = group != 3 && row_id % 11 != 0;
        seed.execute(
            "INSERT INTO marks VALUES(?,?,?,?,?,?)",
            (row_id, group, rank, value, separator, matches_filter),
        )
        .unwrap();
        inputs.push((
            group,
            rank,
            std::cmp::Reverse(row_id),
            value,
            separator,
            matches_filter,
        ));
    }
    seed.commit().unwrap();
    inputs.sort_unstable();
    let reference = |group, included| {
        let mut digits = inputs
            .iter()
            .filter(|&&(g, _, _, _, _, take)| (g, take) == (group, included))
            .flat_map(|&(_, _, _, value, separator, _)| [separator, value.unwrap_or(9)])
            .peekable();
        if digits.peek().is_none() {
            -1
        } else {
            digits.fold(0, |acc, decimal| (10 * acc + i64::from(decimal)) % MODULUS)
        }
    };
    let expected: Vec<_> = (1..=3)
        .map(|g| (g, reference(g, true), reference(g, false)))
        .collect();
    let db = open(&path);
    let groups = block_on(db.read_with(|conn| {
        let folded = || digit_fold(digit, sep).aggregate_order((priority.asc(), id.desc()));
        Ok(marks
            .group_by(lane)
            .select((
                lane,
                folded().aggregate_filter(keep),
                folded().aggregate_filter(keep.eq(false)),
            ))
            .order(lane)
            .load::<(i32, i64, i64)>(conn)?)
    }))
    .unwrap();
    assert_eq!(groups, expected);

    let (no_steps, no_groups) = block_on(db.read_with(|conn| {
        let empty = marks.filter(id.lt(0));
        Ok((
            empty
                .select(digit_fold(digit, sep))
                .get_result::<i64>(conn)?,
            empty
                .group_by(lane)
                .select((lane, digit_fold(digit, sep)))
                .load::<(i32, i64)>(conn)?,
        ))
    }))
    .unwrap();
    assert_eq!(no_steps, -1);
    assert_eq!(no_groups, Vec::<(i32, i64)>::new());

    let wrong_arity = block_on(
        db.read_with(|conn| Ok(sql::<BigInt>("SELECT digit_fold(1)").get_result::<i64>(conn)?)),
    )
    .unwrap_err();
    assert!(
        wrong_arity
            .source()
            .unwrap()
            .to_string()
            .contains("wrong number of arguments")
    );
    block_on(db.close()).unwrap();
}
