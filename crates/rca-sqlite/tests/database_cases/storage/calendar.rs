//! Evaluates ordered calendar modifiers in SQLite, including leap and month boundaries.

use diesel::{
    prelude::*,
    sql_types::{Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, DateModifier};

#[diesel::declare_sql_function]
extern "SQL" {
    #[sql_name = "date"]
    fn shift(input: Nullable<Text>, first: Text, second: Text) -> Nullable<Text>;
    #[sql_name = "date"]
    fn on(input: Nullable<Text>, modifier: Text) -> Nullable<Text>;
    #[sql_name = "datetime"]
    fn timestamp(input: Nullable<Text>, modifier: Text) -> Nullable<Text>;
    #[sql_name = "strftime"]
    fn format_part(format: Text, input: Nullable<Text>) -> Nullable<Text>;
    fn measured_day(input: Text) -> Text;
}

diesel::table! {
    reminders(id) {
        id -> Integer,
        due -> Text,
    }
}

#[test]
fn calendar_shifts_resolve_ambiguity_in_the_callers_order() {
    let db = block_on(Database::temporary().open()).unwrap();
    let values: Vec<Option<String>> = block_on(db.read_with(|conn| {
        let inputs = [
            ("2024-01-31", DateModifier::months(1), DateModifier::FLOOR),
            ("2024-01-31", DateModifier::months(1), DateModifier::CEILING),
            ("2024-02-29", DateModifier::years(1), DateModifier::FLOOR),
            ("2024-02-29", DateModifier::years(1), DateModifier::CEILING),
            (
                "2024-03-31",
                DateModifier::START_OF_MONTH,
                DateModifier::days(-1),
            ),
            (
                "2024-03-31",
                DateModifier::days(-1),
                DateModifier::START_OF_MONTH,
            ),
        ];
        inputs
            .into_iter()
            .map(|(date, a, b)| {
                Ok(diesel::select(shift(Some(date), a, b)).get_result::<Option<String>>(conn)?)
            })
            .collect()
    }))
    .unwrap();
    let days: Vec<_> = values.iter().map(Option::as_deref).collect();
    assert_eq!(
        days,
        [
            "2024-02-29",
            "2024-03-02",
            "2025-02-28",
            "2025-03-01",
            "2024-02-29",
            "2024-03-01"
        ]
        .map(Some)
    );
    block_on(db.close()).unwrap();
}

#[test]
fn parts_weekdays_and_precision_use_the_database_calendar() {
    let db = block_on(Database::temporary().open()).unwrap();
    let weekday = |n| DateModifier::weekday(n).expect("valid SQLite weekday");
    assert_eq!(DateModifier::weekday(7), None);
    assert_eq!(DateModifier::weekday(u8::MAX), None);
    let (thursday, sunday, fraction, iso_week, invalid, null) =
        block_on(db.read_with(move |conn| {
            Ok(diesel::select((
                on(Some("2024-02-29"), weekday(4)),
                on(Some("2024-02-29"), weekday(0)),
                timestamp(
                    Some("2024-03-01T00:30:00.125+01:00"),
                    DateModifier::SUBSECOND,
                ),
                format_part("%G-W%V-%u", Some("2024-12-30")),
                format_part("%Q", Some("2024-12-30")),
                on(None::<&str>, DateModifier::START_OF_MONTH),
            ))
            .get_result::<(
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            )>(conn)?)
        }))
        .unwrap();
    assert_eq!(thursday.as_deref(), Some("2024-02-29"));
    assert_eq!(sunday.as_deref(), Some("2024-03-03"));
    assert_eq!(fraction.as_deref(), Some("2024-02-29 23:30:00.125"));
    assert_eq!(iso_week.as_deref(), Some("2025-W01-1"));
    assert_eq!((invalid, null), (None, None));
    // SQLite reads its own clock once per step. Compare two independent formats
    // in that step without relying on the host's time, timezone, or scheduling.
    let (clock, formatted): (Option<String>, Option<String>) = block_on(db.read_with(|conn| {
        Ok(diesel::select((
            timestamp(Some("now"), DateModifier::SUBSECOND),
            format_part("%Y-%m-%d %H:%M:%f", Some("now")),
        ))
        .get_result(conn)?)
    }))
    .unwrap();
    assert_eq!(clock.unwrap(), formatted.unwrap());
    block_on(db.close()).unwrap();
}

#[test]
fn advancing_the_application_day_rebinds_a_due_list_without_a_write() {
    use std::{
        cell::Cell,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use rca_sqlite::{LiveField, QueryFamily};
    use rusqlite::Connection;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("due.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE reminders(id INTEGER PRIMARY KEY, due TEXT NOT NULL);
         INSERT INTO reminders VALUES(7,'2024-02-29'),(3,'2024-02-28'),(9,'2024-03-01');",
        )
        .unwrap();
    let evaluations = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&evaluations);
    let db = block_on(
        Database::builder(path)
            .configure_connections(move |conn| {
                let counter = Arc::clone(&counter);
                measured_day_utils::register_impl(conn, move |day: String| {
                    counter.fetch_add(1, Ordering::Relaxed);
                    day
                })
            })
            .open(),
    )
    .unwrap();
    let due = QueryFamily::new(|day: &String, conn| {
        Ok(reminders::table
            .filter(reminders::due.le(measured_day(day)))
            .order(reminders::id)
            .select(reminders::id)
            .load::<i32>(conn)?)
    });
    let field = LiveField::new();
    let reader = field.reader();
    let visible = || Arc::clone(reader.snapshot().last_good().unwrap());
    let today = Cell::new("2024-02-28");
    assert!(block_on(
        field.replace(&db, due.bind(today.get().to_owned()))
    ));
    assert_eq!(visible().as_slice(), [3]);
    let initial = evaluations.load(Ordering::Relaxed);
    assert!(initial > 0);

    today.set("2024-02-29");
    let expected: Vec<i32> = oracle
        .prepare("SELECT id FROM reminders WHERE due <= ? ORDER BY id")
        .unwrap()
        .query_map([today.get()], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(expected, [3, 7]);
    assert_eq!(visible().as_slice(), [3]);
    assert_eq!(evaluations.load(Ordering::Relaxed), initial);
    assert!(block_on(
        field.replace(&db, due.bind(today.get().to_owned()))
    ));
    assert_eq!(visible().as_ref(), &expected);
    assert!(evaluations.load(Ordering::Relaxed) > initial);
    block_on(db.close()).unwrap();
}
