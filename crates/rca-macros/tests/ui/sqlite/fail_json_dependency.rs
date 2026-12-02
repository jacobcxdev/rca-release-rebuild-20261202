//! An ordinary JSON model needs the SQLite package that provides the typed keys.

#[derive(rca_macros::JsonFields)]
struct Reminder {
    title: String,
}

fn main() {}
