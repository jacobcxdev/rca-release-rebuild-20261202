//! Uses the driver under its default library name, without the SQLite facade.

use diesel as db;

// Expose the driver to applications that share this database library.
pub use diesel::*;

#[path = "../caller.rs"]
pub mod caller;
