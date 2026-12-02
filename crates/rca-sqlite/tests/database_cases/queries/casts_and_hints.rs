//! Runs SQLite casts, scalar expressions, and planner hints on a managed reader.

use diesel::{
    dsl::sql,
    prelude::*,
    sql_types::{Binary, Double, Integer, Nullable, Text},
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::Database;

#[diesel::declare_sql_function]
extern "SQL" {
    fn sign(value: Nullable<Integer>) -> Nullable<Integer>;
    fn unicode(value: Nullable<Text>) -> Nullable<Integer>;
    fn unhex(value: Nullable<Text>) -> Nullable<Binary>;
    fn zeroblob(size: Integer) -> Binary;
    fn randomblob(size: Integer) -> Binary;
    fn likely(value: Nullable<Integer>) -> Nullable<Integer>;
    fn unlikely(value: Nullable<Integer>) -> Nullable<Integer>;
    fn likelihood(value: Nullable<Integer>, probability: Double) -> Nullable<Integer>;
}

fn open(dir: &tempfile::TempDir) -> Database {
    block_on(
        Database::builder(dir.path().join("scalars.sqlite"))
            .create_if_missing(true)
            .open(),
    )
    .unwrap()
}

#[test]
fn casts_preserve_nulls_but_integer_affinity_does_not_validate_text() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let casts =
        block_on(db.read_with(|conn| {
            [None, Some("-12.9suffix"), Some("é")]
                .into_iter()
                .map(|value| {
                    let integer = value
                        .into_sql::<Nullable<Text>>()
                        .fallible_cast::<Nullable<Integer>>();
                    // Diesel has no SQLite cast target for BLOB. Bind the input and
                    // decode the expression as bytes, including SQL NULL.
                    let bytes = sql::<Nullable<Binary>>("CAST(")
                        .bind::<Nullable<Text>, _>(value)
                        .sql(" AS BLOB)");
                    diesel::select((integer, integer.cast::<Nullable<Text>>(), bytes))
                        .get_result::<(Option<i32>, Option<String>, Option<Vec<u8>>)>(conn)
                })
                .collect::<QueryResult<Vec<_>>>()
                .map_err(Into::into)
        }))
        .unwrap();
    assert_eq!(
        casts,
        [
            (None, None, None),
            (
                Some(-12),
                Some("-12".to_owned()),
                Some(b"-12.9suffix".to_vec())
            ),
            (Some(0), Some("0".to_owned()), Some(vec![0xc3, 0xa9])),
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn scalars_distinguish_invalid_hex_null_and_empty_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let (decoded, signs, code_points, blobs) = block_on(db.read_with(|conn| {
        let decoded = [None, Some(""), Some("00fF"), Some("abc"), Some("x1")]
            .into_iter()
            .map(|value| diesel::select(unhex(value)).get_result::<Option<Vec<u8>>>(conn))
            .collect::<QueryResult<Vec<_>>>()?;
        let signs = [None, Some(i32::MIN), Some(0), Some(i32::MAX)]
            .into_iter()
            .map(|value| diesel::select(sign(value)).get_result::<Option<i32>>(conn))
            .collect::<QueryResult<Vec<_>>>()?;
        let code_points = [None, Some(""), Some("🦀a")]
            .into_iter()
            .map(|value| diesel::select(unicode(value)).get_result::<Option<i32>>(conn))
            .collect::<QueryResult<Vec<_>>>()?;
        let blobs = diesel::select((zeroblob(3), randomblob(9), randomblob(0))).get_result::<(
            Vec<u8>,
            Vec<u8>,
            Vec<u8>,
        )>(conn)?;
        Ok((decoded, signs, code_points, blobs))
    }))
    .unwrap();
    assert_eq!(
        decoded,
        [None, Some(vec![]), Some(vec![0, 255]), None, None]
    );
    assert_eq!(signs, [None, Some(-1), Some(0), Some(1)]);
    assert_eq!(code_points, [None, None, Some(0x1f980)]);
    assert_eq!(blobs.0, [0, 0, 0]);
    // randomblob returns at least one byte. Its contents are not predictable.
    assert_eq!((blobs.1.len(), blobs.2.len()), (9, 1));
    block_on(db.close()).unwrap();
}

#[test]
fn planner_hints_preserve_values_and_require_a_literal_probability() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    block_on(db.read_with(|conn| {
        for value in [None, Some(0), Some(-7)] {
            let hints = diesel::select((
                likely(value),
                unlikely(value),
                likelihood(value, sql::<Double>("0.125")),
            ));
            let generated = diesel::debug_query::<Sqlite, _>(&hints).to_string();
            assert!(generated.contains("SELECT likely("));
            assert!(generated.contains(", unlikely("));
            assert!(generated.contains(", likelihood("));
            let actual = hints.get_result::<(Option<i32>, Option<i32>, Option<i32>)>(conn)?;
            assert_eq!(actual, (value, value, value));
        }
        // A normal Diesel value is a bound parameter, not a SQL literal.
        let error = diesel::select(likelihood(Some(1), 0.125))
            .get_result::<Option<i32>>(conn)
            .unwrap_err();
        assert!(error.to_string().contains("constant between 0.0 and 1.0"));
        Ok(())
    }))
    .unwrap();
    block_on(db.close()).unwrap();
}
