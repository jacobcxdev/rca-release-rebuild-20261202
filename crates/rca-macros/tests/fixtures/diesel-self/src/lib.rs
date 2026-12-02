//! Exercises Draft inside a package that exposes Diesel as its own library.

// The upstream Diesel library uses the same self-alias for generated code.
extern crate self as diesel;
pub use upstream_diesel::*;

table! {
    notes (id) {
        id -> Integer,
        body -> Text,
    }
}

#[derive(rca_macros::Draft)]
#[diesel(table_name = notes)]
#[draft(name = LibraryDraft)]
pub struct LibraryNote {
    pub id: i32,
    pub body: String,
}
