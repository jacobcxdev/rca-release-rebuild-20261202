//! Uses Diesel through a renamed SQLite package with no direct Diesel dependency.

mod notes;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    notes::exercise()
}
