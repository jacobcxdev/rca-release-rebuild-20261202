//! Loads departure-board entries with the route, when one has been assigned.

use diesel::{prelude::*, sqlite::Sqlite};
use futures_executor::block_on;
use rca_sqlite::{Database, relational::cte};
use rusqlite::Connection;

diesel::table! {
    routes (code) {
        code -> Text,
        origin -> Nullable<Text>,
        destination -> Nullable<Text>,
    }
}

diesel::table! {
    departures (id) {
        id -> Integer,
        route_code -> Nullable<Text>,
        departed_at -> Nullable<Integer>,
    }
}

diesel::joinable!(departures -> routes (route_code));
diesel::allow_tables_to_appear_in_same_query!(departures, routes);

diesel::view! {
    board {
        id -> Integer,
        route_code -> Nullable<Text>,
        origin -> Nullable<Text>,
        destination -> Nullable<Text>,
        departed -> Bool,
    }
}

#[derive(Debug, PartialEq, Eq, Queryable, Selectable)]
#[diesel(table_name = routes)]
struct Route {
    // Only the declared, non-null key distinguishes an absent route from an
    // assigned route whose endpoints have not been entered.
    code: String,
    origin: Option<String>,
    destination: Option<String>,
}

#[derive(Debug, PartialEq, Eq, HasQuery)]
#[diesel(table_name = departures, base_query = departures::table.left_join(routes::table))]
struct BoardEntry {
    id: i32,
    #[diesel(embed)]
    route: Option<Route>,
    #[diesel(select_expression = departures::departed_at.is_not_null())]
    departed: bool,
}

#[test]
fn named_projection_keeps_route_identity_and_endpoint_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("departures.sqlite");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE routes(code TEXT PRIMARY KEY, origin TEXT, destination TEXT) WITHOUT ROWID;
             CREATE TABLE departures(id INTEGER PRIMARY KEY, route_code TEXT REFERENCES routes(code),
                                     departed_at INTEGER);
             INSERT INTO routes VALUES('W', 'Works', 'Wharf'), ('U', NULL, NULL);
             INSERT INTO departures VALUES(8, NULL, 31), (4, 'W', 0), (6, 'U', NULL);",
        )
        .unwrap();

    let db = block_on(Database::open(&path)).unwrap();
    let board = block_on(db.read_with(|conn| {
        Ok(BoardEntry::query()
            .order(departures::id)
            .load::<BoardEntry>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        board,
        [
            BoardEntry {
                id: 4,
                route: Some(Route {
                    code: "W".into(),
                    origin: Some("Works".into()),
                    destination: Some("Wharf".into()),
                }),
                departed: true,
            },
            BoardEntry {
                id: 6,
                route: Some(Route {
                    code: "U".into(),
                    origin: None,
                    destination: None,
                }),
                departed: false,
            },
            BoardEntry {
                id: 8,
                route: None,
                departed: true,
            },
        ]
    );
    let reported = block_on(db.read_with(|conn| {
        // SQLite gives each CTE column one name. Expand the optional route
        // into its three fields without repeating the join or its expressions.
        let (id, _, departed) = <BoardEntry as Selectable<Sqlite>>::construct_selection();
        let (code, origin, destination) = <Route as Selectable<Sqlite>>::construct_selection();
        let query = <BoardEntry as diesel::HasQuery<Sqlite>>::query().select((
            id,
            code.nullable(),
            origin.nullable(),
            destination.nullable(),
            departed,
        ));
        Ok(cte(board::view, query)
            .apply(board::view.order(board::id).select((
                board::id,
                board::route_code,
                board::destination,
                board::origin,
                board::departed,
            )))
            .load::<(i32, Option<String>, Option<String>, Option<String>, bool)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        reported,
        [
            (
                4,
                Some("W".into()),
                Some("Wharf".into()),
                Some("Works".into()),
                true
            ),
            (6, Some("U".into()), None, None, false),
            (8, None, None, None, true),
        ]
    );
    block_on(db.close()).unwrap();
}
