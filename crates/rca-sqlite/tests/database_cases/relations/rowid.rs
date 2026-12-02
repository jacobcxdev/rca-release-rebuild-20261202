//! Qualifies storage rowids separately from an application's column named `rowid`.

use std::error::Error as _;

use diesel::{connection::SimpleConnection, prelude::*};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Operation};

diesel::table! {
    stops(code) {
        code -> Text,
        next_code -> Text,
        rowid -> Text,
        #[sql_name = "_rowid_"]
        storage_id -> BigInt,
    }
}

fn open(schema: &'static str) -> Database {
    block_on(
        Database::temporary()
            .migrate(move |conn| conn.batch_execute(schema))
            .open(),
    )
    .unwrap()
}

#[test]
fn a_self_join_distinguishes_storage_ids_from_declared_rowid_columns() {
    let db = open(
        "CREATE TABLE stops(code TEXT PRIMARY KEY, next_code TEXT NOT NULL, rowid TEXT NOT NULL);
         INSERT INTO stops(_rowid_,code,next_code,rowid)
             VALUES(-9,'hill','quay','H'),(4294967301,'quay','hill','Q');
         INSERT INTO stops(code,next_code,rowid) VALUES('park','quay','P');",
    );

    let edges = block_on(db.read_with(|conn| {
        let (origin, destination) = diesel::alias!(stops as origin, stops as destination);
        Ok(origin
            .inner_join(
                destination.on(origin
                    .field(stops::next_code)
                    .eq(destination.field(stops::code))),
            )
            .order(origin.field(stops::code))
            .select((
                origin.field(stops::storage_id),
                origin.field(stops::rowid),
                destination.field(stops::storage_id),
                destination.field(stops::rowid),
            ))
            .load::<(i64, String, i64, String)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        edges,
        [
            (-9, "H".to_owned(), 4_294_967_301, "Q".to_owned()),
            (4_294_967_302, "P".to_owned(), 4_294_967_301, "Q".to_owned()),
            (4_294_967_301, "Q".to_owned(), -9, "H".to_owned()),
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn the_same_projection_rejects_a_without_rowid_file_but_its_declared_key_works() {
    let db = open(
        "CREATE TABLE stops(code TEXT PRIMARY KEY, next_code TEXT NOT NULL, rowid TEXT NOT NULL)
             WITHOUT ROWID;
         INSERT INTO stops VALUES('park','park','public');",
    );
    let error = block_on(db.read_with(|conn| {
        let stop = diesel::alias!(stops as stop);
        Ok(stop
            .select(stop.field(stops::storage_id))
            .load::<i64>(conn)?)
    }))
    .unwrap_err();
    assert_eq!(
        (error.operation(), error.kind()),
        (Operation::Read, ErrorKind::Query)
    );
    let message = error.source().unwrap().to_string();
    assert!(message.contains("no such column") && message.contains("_rowid_"));
    let public = block_on(db.read_with(|conn| {
        Ok(stops::table
            .find("park")
            .select(stops::rowid)
            .first::<String>(conn)?)
    }))
    .unwrap();
    assert_eq!(public, "public");
    block_on(db.close()).unwrap();
}
