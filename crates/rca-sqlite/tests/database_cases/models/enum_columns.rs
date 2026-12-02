//! Edits a two-case delivery address in a legacy column layout and an opt-in JSON envelope.

use std::io;

use diesel::{prelude::*, sql_types::Text};
use futures_executor::block_on;
use rca_sqlite::{Database, ErrorKind, ReadError, ReadResult};
use rusqlite::Connection;
use serde::{Deserialize, Deserializer, Serialize};

diesel::table! {
    deliveries (id) {
        id -> Integer,
        mailbox -> Nullable<Text>,
        depot -> Nullable<Text>,
        aisle -> Nullable<Integer>,
        shelf -> Nullable<Integer>,
        directions -> Nullable<Text>,
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Point {
    #[serde(rename = "aisleNumber")]
    aisle: i32,
    #[serde(rename = "shelfNumber")]
    shelf: i32,
    #[serde(rename = "accessNote", skip_serializing_if = "Option::is_none")]
    directions: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Pickup {
    #[serde(rename = "depotName")]
    depot: String,
    #[serde(rename = "collectionPoint", skip_serializing_if = "Option::is_none")]
    point: Option<Point>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Cases")]
enum Route {
    #[serde(rename = "byPost")]
    Post(String),
    #[serde(rename = "collect")]
    Collect(Pickup),
}

// Ignore future keys. A recognised key must have a payload, even if another
// valid case is present. Ordinary Option deserialisation would swallow NULL.
#[derive(Deserialize)]
struct Cases {
    #[serde(default, rename = "byPost", deserialize_with = "present")]
    post: Option<String>,
    #[serde(default, deserialize_with = "present")]
    collect: Option<Pickup>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    decoder: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(decoder).map(Some)
}

impl TryFrom<Cases> for Route {
    type Error = &'static str;

    fn try_from(cases: Cases) -> Result<Self, Self::Error> {
        match (cases.post, cases.collect) {
            (Some(mailbox), None) => Ok(Self::Post(mailbox)),
            (None, Some(pickup)) => Ok(Self::Collect(pickup)),
            _ => Err("expected exactly one known delivery case"),
        }
    }
}

#[derive(Debug, Default, Queryable, Selectable, Insertable, AsChangeset)]
#[diesel(table_name = deliveries, treat_none_as_null = true, treat_none_as_default_value = false)]
struct Columns {
    mailbox: Option<String>,
    depot: Option<String>,
    aisle: Option<i32>,
    shelf: Option<i32>,
    directions: Option<String>,
}

impl From<Route> for Columns {
    fn from(route: Route) -> Self {
        let mut columns = Self::default();
        match route {
            Route::Post(mailbox) => columns.mailbox = Some(mailbox),
            Route::Collect(Pickup { depot, point }) => {
                columns.depot = Some(depot);
                if let Some(point) = point {
                    columns.aisle = Some(point.aisle);
                    columns.shelf = Some(point.shelf);
                    columns.directions = point.directions;
                }
            }
        }
        columns
    }
}

impl TryFrom<Columns> for Route {
    type Error = io::Error;

    fn try_from(fields: Columns) -> Result<Self, Self::Error> {
        match (
            fields.mailbox,
            fields.depot,
            fields.aisle,
            fields.shelf,
            fields.directions,
        ) {
            (Some(mailbox), None, None, None, None) => Ok(Self::Post(mailbox)),
            (None, Some(depot), None, None, None) => {
                Ok(Self::Collect(Pickup { depot, point: None }))
            }
            (None, Some(depot), Some(aisle), Some(shelf), directions) => {
                Ok(Self::Collect(Pickup {
                    depot,
                    point: Some(Point {
                        aisle,
                        shelf,
                        directions,
                    }),
                }))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete or conflicting delivery columns",
            )),
        }
    }
}

fn load(db: &Database, key: i32) -> ReadResult<Route> {
    block_on(db.read_with(move |conn| {
        let columns = deliveries::table
            .find(key)
            .select(Columns::as_select())
            .first::<Columns>(conn)?;
        Route::try_from(columns).map_err(ReadError::application)
    }))
}

fn counter() -> Route {
    Route::Collect(Pickup {
        depot: "East".into(),
        point: Some(Point {
            aisle: 7,
            shelf: 3,
            directions: Some("side door".into()),
        }),
    })
}

#[test]
fn switching_cases_clears_old_columns_and_incomplete_legacy_rows_fail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("deliveries.sqlite");
    let oracle = Connection::open(&path).unwrap();
    // There is deliberately no CHECK to reject the independent legacy rows.
    oracle
        .execute_batch(
            "CREATE TABLE deliveries(id INTEGER PRIMARY KEY, mailbox TEXT, depot TEXT,
                                 aisle INTEGER, shelf INTEGER, directions TEXT);",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    block_on(db.write(|conn| {
        for (id, route) in [
            (1, counter()),
            (2, Route::Post("Annex".into())),
            (
                3,
                Route::Collect(Pickup {
                    depot: "West".into(),
                    point: None,
                }),
            ),
        ] {
            diesel::insert_into(deliveries::table)
                .values((deliveries::id.eq(id), Columns::from(route)))
                .execute(conn)?;
        }
        Ok::<_, diesel::result::Error>(())
    }))
    .unwrap();
    let pickups = || {
        block_on(db.read_with(|conn| {
            Ok(deliveries::table
                .filter(deliveries::depot.is_not_null())
                .select(deliveries::id)
                .order(deliveries::id)
                .load::<i32>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(pickups(), [1, 3]);
    assert_eq!(load(&db, 1).unwrap(), counter());
    assert_eq!(load(&db, 2).unwrap(), Route::Post("Annex".into()));
    assert_eq!(
        load(&db, 3).unwrap(),
        Route::Collect(Pickup {
            depot: "West".into(),
            point: None
        })
    );

    block_on(db.write(|conn| {
        diesel::update(deliveries::table.find(1))
            .set(Columns::from(Route::Post("Box 4".into())))
            .execute(conn)?;
        diesel::update(deliveries::table.find(2))
            .set(Columns::from(counter()))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(pickups(), [2, 3]);
    assert_eq!(load(&db, 1).unwrap(), Route::Post("Box 4".into()));
    assert_eq!(load(&db, 2).unwrap(), counter());
    let valid: i32 = oracle.query_row(
        "SELECT count(*) FROM deliveries WHERE
          (id=1 AND mailbox='Box 4' AND depot IS NULL AND aisle IS NULL AND shelf IS NULL AND directions IS NULL)
          OR (id=2 AND mailbox IS NULL AND depot='East' AND aisle=7 AND shelf=3 AND directions='side door')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(valid, 2);

    oracle
        .execute_batch(
            "INSERT INTO deliveries VALUES
          (4,NULL,NULL,NULL,NULL,NULL), (5,'Box 1','East',7,3,NULL),
          (6,NULL,'East',7,NULL,NULL), (7,NULL,'East',NULL,NULL,'orphaned note'),
          (8,NULL,'East',0,5,NULL);",
        )
        .unwrap();
    for invalid in 4..=7 {
        assert_eq!(
            load(&db, invalid).unwrap_err().kind(),
            ErrorKind::Application
        );
    }
    assert_eq!(
        load(&db, 8).unwrap(),
        Route::Collect(Pickup {
            depot: "East".into(),
            point: Some(Point {
                aisle: 0,
                shelf: 5,
                directions: None
            })
        })
    );
    block_on(db.close()).unwrap();
}

#[test]
fn a_conditional_json_switch_replaces_only_the_active_case_and_keeps_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shipments.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            r#"CREATE TABLE shipments(id INTEGER PRIMARY KEY, envelope TEXT NOT NULL);
        INSERT INTO shipments VALUES (1,'{"route":{"byPost":"Box 4"},"tracking":10}'),
          (2,'{"route":{"collect":{"depotName":"West"}},"tracking":20}');"#,
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let payload = serde_json::to_string(&counter()).unwrap();
    let changed = block_on(db.write(move |conn| {
        diesel::sql_query(
            "UPDATE shipments SET envelope=json_set(envelope,'$.route',json(?))
                           WHERE json_type(envelope,'$.route.byPost')='text'",
        )
        .bind::<Text, _>(payload)
        .execute(conn)
    }))
    .unwrap();
    assert_eq!(changed, 1);
    let (envelope, label, aisle, shelf): (String, String, i32, i32) = oracle
        .query_row(
            "SELECT envelope, json_extract(envelope,'$.route.collect.depotName'),
             json_extract(envelope,'$.route.collect.collectionPoint.aisleNumber'),
             json_extract(envelope,'$.route.collect.collectionPoint.shelfNumber')
         FROM shipments WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!((label.as_str(), aisle, shelf), ("East", 7, 3));
    let doc: serde_json::Value = serde_json::from_str(&envelope).unwrap();
    assert_eq!(
        doc,
        serde_json::json!({"route":{"collect":{"depotName":"East","collectionPoint":{
        "aisleNumber":7,"shelfNumber":3,"accessNote":"side door"}}},"tracking":10})
    );
    assert_eq!(
        serde_json::from_value::<Route>(doc["route"].clone()).unwrap(),
        counter()
    );
    let untouched: String = oracle
        .query_row("SELECT envelope FROM shipments WHERE id=2", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(
        untouched,
        r#"{"route":{"collect":{"depotName":"West"}},"tracking":20}"#
    );

    for invalid in [
        "{}",
        r#"{"future":{}}"#,
        r#"{"byPost":"Box 1","collect":{"depotName":"East"}}"#,
        r#"{"byPost":"Box 1","collect":null}"#,
        r#"{"collect":{"depotName":"East","collectionPoint":{"aisleNumber":4}}}"#,
        r#"{"depot":"East","aisle":7,"shelf":3}"#,
    ] {
        assert!(serde_json::from_str::<Route>(invalid).is_err(), "{invalid}");
    }
    assert_eq!(
        serde_json::from_str::<Route>(r#"{"future":{},"byPost":"Box 1"}"#).unwrap(),
        Route::Post("Box 1".into())
    );
    block_on(db.close()).unwrap();
}
