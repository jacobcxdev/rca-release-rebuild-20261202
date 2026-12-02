//! Checks FTS argument errors and the statement shape used for ranking.

use std::{
    ffi::{CString, NulError},
    sync::{Arc, Mutex},
};

use diesel::{
    connection::{InstrumentationEvent, SimpleConnection as _},
    expression::AsExpression,
    prelude::*,
    result::Error::SerializationError,
    serialize::{self, IsNull, Output, ToSql},
    sql_types::{Integer, Text},
    sqlite::Sqlite,
};

use super::{Pattern, Ranking, aux, index, matches};
use crate::relational::Values;

diesel::table! {
    notes (rowid) {
        rowid -> BigInt,
        #[sql_name = "notes"]
        cursor -> BigInt,
        rank -> Nullable<Double>,
        body -> Text,
    }
}

/// An FTS marker must survive SQLite's native, NUL-terminated text interface.
#[derive(Debug, AsExpression)]
#[diesel(sql_type = Text)]
struct Marker<'a>(&'a str);

impl ToSql<Text, Sqlite> for Marker<'_> {
    fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, Sqlite>) -> serialize::Result {
        CString::new(self.0)?;
        out.set_value(self.0);
        Ok(IsNull::No)
    }
}

#[test]
fn auxiliary_functions_return_the_original_marker_error() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        "CREATE VIRTUAL TABLE notes USING fts5(body);
         INSERT INTO notes(body) VALUES('needle')",
    )
    .unwrap();

    for marker in ["<\0bad", "<"] {
        let matched = notes::table.filter(matches(notes::body, Pattern::Phrase("needle")));
        let highlight = matched
            .select(aux::highlight(notes::cursor, 0, Marker(marker), ">"))
            .first::<Option<String>>(&mut conn);
        let snippet = matched
            .select(aux::snippet(
                notes::cursor,
                0,
                Marker(marker),
                ">",
                "...",
                4,
            ))
            .first::<Option<String>>(&mut conn);

        for result in [highlight, snippet] {
            if marker == "<" {
                assert_eq!(result.unwrap().as_deref(), Some("<needle>"));
            } else {
                assert!(matches!(result, Err(SerializationError(cause))
                    if cause.downcast_ref::<NulError>().is_some_and(|e| e.nul_position() == 1)));
            }
        }
    }
}

#[test]
fn fixed_rank_weights_reuse_one_statement_but_variable_rows_do_not() {
    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute("CREATE VIRTUAL TABLE notes USING fts5(title, body)")
        .unwrap();
    let cached = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::clone(&cached);
    conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
        if let InstrumentationEvent::CacheQuery { sql, .. } = event {
            events.lock().unwrap().push(sql.to_owned());
        }
    });

    // Supply weights in the reverse of their physical column order.
    for (weight, expected) in [(2.0, "bm25(1.0,2.0)"), (3.0, "bm25(1.0,3.0)")] {
        let query = diesel::select(Ranking {
            table: index(notes::cursor, notes::rank).table,
            schema: (),
            weights: [("body", weight), ("title", 1.0)],
            cursor: std::marker::PhantomData::<fn() -> notes::cursor>,
        });
        assert_eq!(query.get_result::<String>(&mut conn).unwrap(), expected);
    }
    for rows in [&[(1,)][..], &[(1,), (2,)][..]] {
        let query = Values::<(Integer,), _>::new(rows);
        assert_eq!(query.load::<(i32,)>(&mut conn).unwrap(), rows);
    }

    let cached = cached.lock().unwrap();
    assert_eq!(cached.len(), 1);
    assert!(cached[0].contains("LEFT JOIN (VALUES (?,?),(?,?))"));
}
