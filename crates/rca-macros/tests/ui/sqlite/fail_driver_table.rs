//! Errors for empty tables and column names that match their table link to Diesel's `table!` documentation.

extern crate app_db as diesel;

diesel::table! {}

diesel::table! {
    tasks (id) {
        id -> Integer,
        tasks -> Text,
    }
}
