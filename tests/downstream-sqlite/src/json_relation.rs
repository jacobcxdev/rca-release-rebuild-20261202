//! Finds ordered pairs of JSONB objects by the value of a renamed field.

use database::{
    Database,
    diesel::{
        self,
        connection::SimpleConnection,
        dsl::{json_extract_integer, json_type_with_path},
        prelude::*,
        sql_types::Jsonb,
    },
    json::{Decoded, Document, JsonFields},
};

diesel::table! {
    timelines(id) {
        id -> Integer,
        events -> Jsonb,
    }
}
// Each root is an array. The query selects only object elements, so SQLite
// returns JSONB rather than a scalar in the value column.
diesel::view! {
    #[sql_name = "jsonb_each"]
    events {
        json -> Jsonb,
        key -> BigInt,
        value -> Jsonb,
        #[sql_name = "type"]
        kind -> Text,
    }
}
diesel::allow_tables_to_appear_in_same_query!(timelines, events);

#[derive(JsonFields)]
struct Reading {
    #[serde(rename = "wire.level")]
    level: i32,
}

pub(super) async fn exercise(db: &Database) -> Result<(), Box<dyn std::error::Error>> {
    db.write(|conn| {
        conn.batch_execute(
            r#"CREATE TABLE timelines(id INTEGER PRIMARY KEY,
                   events BLOB NOT NULL CHECK(json_type(events)='array'));
               INSERT INTO timelines VALUES
                   (10,jsonb('[{"wire.level":true},{"level":1},{"wire.level":1},{"wire.level":2}]')),
                   (20,jsonb('[{"wire.level":2},{"wire.level":1}]')),
                   (30,jsonb('[{"wire.level":1.0},{},{"wire.level":2}]'));"#,
        )
    })
    .await?;

    let pairs = db
        .read_with(|conn| {
            let (a, b) = diesel::alias!(events as earlier, events as later);
            let low = Reading { level: 1 };
            let high = Reading { level: 2 };
            let level = Reading::JSON_LEVEL.path();
            // Both true and 1.0 compare equal to integer 1 after SQL extraction.
            // Check the representation independently of the value comparison.
            Ok(timelines::table
                .inner_join(a.on(a.field(events::json).eq(timelines::events)))
                .inner_join(b.on(b.field(events::json).eq(timelines::events)))
                .filter(
                    a.field(events::kind)
                        .eq("object")
                        .and(b.field(events::kind).eq("object")),
                )
                .filter(a.field(events::key).lt(b.field(events::key)))
                .filter(
                    json_type_with_path::<Jsonb, _, _>(a.field(events::value), level.as_str())
                        .eq("integer"),
                )
                .filter(
                    json_type_with_path::<Jsonb, _, _>(b.field(events::value), level.as_str())
                        .eq("integer"),
                )
                .filter(
                    json_extract_integer::<Jsonb, _, _>(a.field(events::value), level.as_str())
                        .eq(low.level),
                )
                .filter(
                    json_extract_integer::<Jsonb, _, _>(b.field(events::value), level.as_str())
                        .eq(high.level),
                )
                .order((timelines::id, a.field(events::key), b.field(events::key)))
                .select((
                    timelines::id,
                    a.field(events::key),
                    b.field(events::key),
                    Document::<Reading, _>::new(b.field(events::value))
                        .at(Reading::JSON_LEVEL.path()),
                ))
                .load::<(i32, i64, i64, Option<Decoded<i32>>)>(conn)?)
        })
        .await?;
    assert_eq!(pairs, [(10, 2, 3, Some(Decoded(2)))]);
    Ok(())
}
