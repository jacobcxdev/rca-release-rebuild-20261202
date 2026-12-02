//! Checks which requests share a key and how stored scalar values cross the reader boundary.

use std::{collections::HashSet, error::Error as _, fmt::Debug};

use diesel::{
    Connection, SqliteConnection,
    connection::SimpleConnection,
    result::{Error as DieselError, UnexpectedNullError},
};

use crate::projection::{Projection, known_row};
use crate::{ErrorKind, Operation, QueryFamily, Request, by_key};

diesel::table! {
    main.samples (id) {
        id -> Integer,
        label -> Text,
        alternate -> Text,
        large -> BigInt,
        payload -> Binary,
        count -> Integer,
    }
}
diesel::table! { main.archive (id) { id -> Integer, label -> Text, } }
mod unqualified {
    diesel::table! { samples (id) { id -> Integer, label -> Text, } }
}
mod other_key {
    diesel::table! { main.samples (sequence) { sequence -> Integer, label -> Text, } }
}

#[test]
fn shared_request_identity_includes_the_whole_address() {
    let first = by_key(samples::label, 1);
    let mut requests = HashSet::from([first.clone()]);
    assert!(!requests.insert(by_key(samples::label, 1)));

    for other in [
        by_key(samples::label, 2),
        by_key(samples::alternate, 1),
        by_key(archive::label, 1),
        by_key(unqualified::samples::label, 1),
        by_key(other_key::samples::label, 1),
    ] {
        assert_ne!(first, other);
        assert!(requests.insert(other));
    }

    let custom = QueryFamily::new(|id, conn| by_key(samples::label, *id).fetch(conn));
    assert!(known_row(&custom.bind(1)).is_none());
}

#[test]
fn all_scalar_decoders_distinguish_stored_values_absent_rows_and_invalid_nulls() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    // SQLite permits NULL here, but the Diesel columns deliberately do not.
    conn.batch_execute(
        "CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT, large INTEGER, payload BLOB, count INTEGER);
         INSERT INTO samples VALUES(1, '', 8000000008, X'00FF80', -17);
         INSERT INTO samples(id) VALUES(2);",
    )
    .unwrap();

    check_scalar(&mut conn, |id| by_key(samples::label, id), String::new());
    check_scalar(
        &mut conn,
        |id| by_key(samples::large, id),
        8_000_000_008_i64,
    );
    check_scalar(
        &mut conn,
        |id| by_key(samples::payload, id),
        vec![0, 255, 128],
    );
    check_scalar(&mut conn, |id| by_key(samples::count, id), -17_i32);
}

fn check_scalar<T: Debug + Eq + 'static>(
    conn: &mut SqliteConnection,
    request: impl Fn(i32) -> Projection<T>,
    expected: T,
) where
    Projection<T>: Request<Output = Option<T>>,
{
    let first = request(1);
    let address = known_row(&first).expect("a built-in scalar has a known row");
    assert!(!address.disjoint("samples", 1));
    assert_eq!(first.fetch(conn).unwrap(), Some(expected));
    assert_eq!(request(3).fetch(conn).unwrap(), None);

    let error = request(2).fetch(conn).unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Read, ErrorKind::Query)
    );
    let Some(DieselError::DeserializationError(cause)) =
        error.source().and_then(|e| e.downcast_ref::<DieselError>())
    else {
        panic!("expected a stored NULL to fail decoding: {error:?}");
    };
    assert!(cause.is::<UnexpectedNullError>());
}
