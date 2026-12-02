//! Checks ordered application setup on the real writer and reader.

use std::{error::Error as _, io, sync::mpsc};

use diesel::{
    connection::SimpleConnection,
    dsl::sql,
    prelude::*,
    result::Error as DieselError,
    sql_types::Integer,
    sqlite::{AuthorizerContext, AuthorizerDecision},
};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, Operation};

fn reads_only(conn: &mut SqliteConnection) -> QueryResult<bool> {
    sql::<Integer>("PRAGMA query_only")
        .get_result::<i32>(conn)
        .map(|flag| flag != 0)
}

fn compare(conn: &mut SqliteConnection) -> QueryResult<i32> {
    sql::<Integer>("SELECT 'ab' = 'cd' COLLATE by_length").get_result(conn)
}

#[test]
fn later_setup_can_use_earlier_collations_on_each_connection() {
    let (report, events) = mpsc::channel();
    let db = block_on(
        Database::temporary()
            .configure_connections(|conn| {
                conn.register_collation("by_length", |right, left| left.len().cmp(&right.len()))
            })
            .configure_connections(move |conn| -> QueryResult<()> {
                let reader = reads_only(conn)?;
                report.send((reader, compare(conn)?)).unwrap();
                Ok(())
            })
            .open(),
    )
    .unwrap();
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [(false, 1), (true, 1)]
    );
    assert_eq!(block_on(db.write(compare)).unwrap(), 1);
    assert_eq!(
        block_on(db.read_with(|conn| Ok(compare(conn)?))).unwrap(),
        1
    );
    block_on(db.close()).unwrap();
}

#[test]
fn later_setup_keeps_the_earlier_column_restriction_on_both_connections() {
    let db = block_on(
        Database::temporary()
            .configure_connections(|conn| -> QueryResult<()> {
                conn.on_authorize(|action| match action {
                    AuthorizerContext::Read(read)
                        if read.table == Some("readings") && read.column == Some("hidden") =>
                    {
                        AuthorizerDecision::Deny
                    }
                    _ => AuthorizerDecision::Allow,
                });
                Ok(())
            })
            .configure_connections(|conn| {
                conn.register_collation("by_length", |right, left| left.len().cmp(&right.len()))
            })
            .migrate(|conn| {
                conn.batch_execute("CREATE TABLE readings AS SELECT 7 AS visible, 9 AS hidden")
            })
            .open(),
    )
    .unwrap();

    let inspect = |conn: &mut SqliteConnection| -> QueryResult<_> {
        // The allowed query also proves the later callback ran on this connection.
        let visible =
            sql::<Integer>("SELECT visible FROM readings WHERE 'ab' = 'cd' COLLATE by_length")
                .get_result::<i32>(conn)?;
        let Err(DieselError::DatabaseError(_, denied)) =
            sql::<Integer>("SELECT hidden FROM readings").get_result::<i32>(conn)
        else {
            panic!("expected SQLite to deny the hidden column");
        };
        assert!(denied.message().contains("readings.hidden"));
        Ok((reads_only(conn)?, visible))
    };
    assert_eq!(block_on(db.write(inspect)).unwrap(), (false, 7));
    assert_eq!(
        block_on(db.read_with(move |conn| Ok(inspect(conn)?))).unwrap(),
        (true, 7)
    );
    block_on(db.close()).unwrap();
}

#[test]
fn a_failed_setup_stops_later_callbacks_and_returns_the_original_error() {
    for fail_on_reader in [false, true] {
        let (report, events) = mpsc::channel();
        let first = report.clone();
        let last = report.clone();
        let error = block_on(
            Database::temporary()
                .configure_connections(move |conn| -> QueryResult<()> {
                    first.send((reads_only(conn)?, 'A')).unwrap();
                    Ok(())
                })
                .configure_connections(move |conn| -> Result<(), io::Error> {
                    let reader = reads_only(conn).map_err(io::Error::other)?;
                    report.send((reader, 'B')).unwrap();
                    if reader == fail_on_reader {
                        return Err(io::Error::other("setup refused this handle"));
                    }
                    Ok(())
                })
                .configure_connections(move |conn| -> QueryResult<()> {
                    last.send((reads_only(conn)?, 'C')).unwrap();
                    Ok(())
                })
                .open(),
        )
        .unwrap_err();
        assert_eq!(error.operation(), Operation::Configure);
        assert_eq!(error.kind(), ErrorKind::Configuration);
        let cause = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(cause.to_string(), "setup refused this handle");
        let steps = events.try_iter().collect::<Vec<_>>();
        if fail_on_reader {
            assert_eq!(
                steps,
                [
                    (false, 'A'),
                    (false, 'B'),
                    (false, 'C'),
                    (true, 'A'),
                    (true, 'B')
                ]
            );
        } else {
            assert_eq!(steps, [(false, 'A'), (false, 'B')]);
        }
    }
}
