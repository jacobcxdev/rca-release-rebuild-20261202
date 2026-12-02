//! Compares indexed ordering, equality, and LIKE on an installed UTF-8 text column.

use std::{error::Error, str};

use diesel::{
    collation::{Binary, Custom, NoCase, RTrim},
    connection::{DefaultLoadingMode, SimpleConnection},
    prelude::*,
    sql_types,
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::{Database, Operation};
use rusqlite::Connection as RawConnection;

diesel::table! {
    words(id) {
        id -> Integer,
        word -> Text,
    }
}

const LOWER: Custom = Custom("lower_v1");

fn install(conn: &mut SqliteConnection) -> QueryResult<()> {
    // Diesel 2.4 passes the right operand first. This application compares
    // lowercase strings; it does not normalise canonically equivalent text.
    conn.register_collation(LOWER.0, |right, left| {
        left.to_lowercase().cmp(&right.to_lowercase())
    })
}

#[derive(QueryableByName)]
struct Bytes {
    #[diesel(sql_type = sql_types::Binary)]
    bytes: Vec<u8>,
}

fn admit_utf8(conn: &mut SqliteConnection) -> Result<(), Box<dyn Error + Send + Sync>> {
    // Validate the installed bytes before creating or using an application index.
    // NOT INDEXED bypasses any existing index; CAST avoids decoding TEXT as &str.
    let rows = diesel::sql_query("SELECT CAST(word AS BLOB) AS bytes FROM words NOT INDEXED")
        .load_iter::<Bytes, DefaultLoadingMode>(conn)?;
    for row in rows {
        str::from_utf8(&row?.bytes)?;
    }
    Ok(())
}

#[derive(QueryableByName)]
struct Id {
    #[diesel(sql_type = sql_types::Integer)]
    id: i32,
}

#[derive(Debug, PartialEq, Eq)]
struct Comparison {
    ordered_bytes: Vec<Vec<u8>>,
    equal_ids: Vec<i32>,
}

fn reference(conn: &mut SqliteConnection) -> QueryResult<Comparison> {
    // Exhaust the non-identity lowercase keys in this corpus independently of
    // the application's Unicode conversion. Force scans to exercise this callback.
    fn key(input: &str) -> &str {
        match input {
            "AB" => "ab",
            "É" => "é",
            "E\u{301}" => "e\u{301}",
            other => other,
        }
    }
    conn.register_collation("lower_v1", |right, left| key(left).cmp(key(right)))?;
    let ordered_bytes = diesel::sql_query(
        "SELECT CAST(word AS BLOB) AS bytes FROM words NOT INDEXED ORDER BY word COLLATE lower_v1, id",
    )
    .load::<Bytes>(conn)?
    .into_iter()
    .map(|row| row.bytes)
    .collect();
    let equal_ids = diesel::sql_query(
        "SELECT id FROM words NOT INDEXED WHERE word COLLATE lower_v1 = 'é' ORDER BY id",
    )
    .load::<Id>(conn)?
    .into_iter()
    .map(|row| row.id)
    .collect();
    Ok(Comparison {
        ordered_bytes,
        equal_ids,
    })
}

fn check(conn: &mut SqliteConnection) -> QueryResult<Comparison> {
    use words::dsl::{id, word};

    let ids = || words::table.select(id).order(id).into_boxed::<Sqlite>();
    let cases: [(_, &[i32]); 8] = [
        (ids().filter(word.collate(Binary).eq("ab")), &[1]),
        (ids().filter(word.collate(NoCase).eq("ab")), &[1, 2]),
        (ids().filter(word.collate(RTrim).eq("ab")), &[1, 3]),
        (ids().filter(word.collate(NoCase).eq("é")), &[6]),
        (ids().filter(word.like("ab")), &[1, 2]),
        (ids().filter(word.collate(Binary).like("ab")), &[1, 2]),
        (ids().filter(word.like("é")), &[6]),
        (ids().filter(word.collate(LOWER).like("é")), &[6]),
    ];
    for (query, expected) in cases {
        assert_eq!(query.load::<i32>(conn)?, expected);
    }

    // This order differs from binary sorting and preserves both Unicode spellings.
    for sql in [
        "SELECT id FROM words INDEXED BY words_lower ORDER BY word COLLATE lower_v1, id",
        "SELECT id FROM words NOT INDEXED ORDER BY word COLLATE lower_v1, id",
    ] {
        let sorted = diesel::sql_query(sql).load::<Id>(conn)?;
        assert!(
            sorted
                .into_iter()
                .map(|row| row.id)
                .eq([1, 2, 4, 3, 7, 8, 9, 5, 6])
        );
    }
    let unknown = ids()
        .filter(word.collate(Custom("missing_v1")).eq("ab"))
        .load::<i32>(conn)
        .unwrap_err();
    assert!(
        matches!(unknown, diesel::result::Error::DatabaseError(_, cause)
        if cause.message() == "no such collation sequence: missing_v1")
    );
    let ordered_bytes = words::table
        .select(word)
        .order((word.collate(LOWER), id))
        .load::<String>(conn)?
        .into_iter()
        .map(String::into_bytes)
        .collect();
    let equal_ids = ids().filter(word.collate(LOWER).eq("é")).load(conn)?;
    Ok(Comparison {
        ordered_bytes,
        equal_ids,
    })
}

#[test]
fn indexed_and_scanned_comparisons_agree_on_both_connections_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ordering.sqlite");
    let oracle = RawConnection::open(&path).unwrap();
    oracle
        .execute_batch("CREATE TABLE words(id INTEGER PRIMARY KEY, word TEXT NOT NULL)")
        .unwrap();
    for name in [
        "ab", "AB", "ab ", "ab\t", "É", "é", "e\u{301}", "E\u{301}", "zz",
    ] {
        oracle
            .execute("INSERT INTO words(word) VALUES (?)", [name])
            .unwrap();
    }
    drop(oracle);
    for _ in 0..2 {
        let db = block_on(
            Database::builder(&path)
                .configure_connections(install)
                .migrate(|conn| {
                    admit_utf8(conn)?;
                    conn.batch_execute(
                        "CREATE INDEX IF NOT EXISTS words_lower ON words(word COLLATE lower_v1)",
                    )?;
                    Ok::<_, Box<dyn Error + Send + Sync>>(())
                })
                .open(),
        )
        .unwrap();
        let mut reader = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        admit_utf8(&mut reader).unwrap();
        let expected = reference(&mut reader).unwrap();
        assert_eq!(expected.equal_ids, [5, 6]);
        assert_eq!(
            expected
                .ordered_bytes
                .iter()
                .map(Vec::as_slice)
                .collect::<Vec<_>>(),
            [
                "ab", "AB", "ab\t", "ab ", "e\u{301}", "E\u{301}", "zz", "É", "é"
            ]
            .map(str::as_bytes)
        );
        assert_eq!(
            block_on(db.read_with(|conn| Ok(check(conn)?))).unwrap(),
            expected
        );
        assert_eq!(block_on(db.write(check)).unwrap(), expected);
        block_on(db.close()).unwrap();
    }
}

#[test]
fn application_admission_rejects_malformed_text_without_running_a_string_comparator() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unsupported.sqlite");
    let oracle = RawConnection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE words(id INTEGER PRIMARY KEY, word TEXT NOT NULL);
             INSERT INTO words(word) VALUES ('é'),(CAST(X'80' AS TEXT));",
        )
        .unwrap();
    // Do not register or invoke the string callback on an unqualified file.
    let refusal = block_on(Database::builder(&path).migrate(admit_utf8).open()).unwrap_err();
    assert_eq!(refusal.operation(), Operation::Migrate);
    assert!(refusal.source().unwrap().is::<str::Utf8Error>());
    let bytes: Vec<u8> = oracle
        .query_row(
            "SELECT CAST(word AS BLOB) FROM words WHERE id=2",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(bytes, [0x80]);
}
