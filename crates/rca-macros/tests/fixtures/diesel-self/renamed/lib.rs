//! Uses a renamed driver directly. No crate called `diesel` is in the extern prelude.

use engine as db;

#[path = "../caller.rs"]
pub mod caller;
