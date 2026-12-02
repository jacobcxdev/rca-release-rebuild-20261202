#![deny(rustdoc::broken_intra_doc_links)]
#![deny(unsafe_code)]

//! Reads and writes local SQLite files with Diesel.
//!
//! An application owns its schema, queries, and migrations. Database work runs
//! off the caller's executor. The database does not require an RCA Store or Tokio.
//! Use [`diesel`] for schema macros, query traits, and connection types.
//! Use [`diesel_migrations`] for migrations. Both come from this crate.
//! The separate upstream Diesel package defines different Rust types.
//!
//! Start with [`Database::builder`] to create or migrate a file. Use
//! [`Database::write`] for a transaction and [`Database::read_with`] for a
//! fresh answer. For a reusable query, bind parameters on a [`QueryFamily`]
//! or implement [`Request`] for an application type. Use
//! [`Database::observe`] to suppress equal answers or [`Database::observe_latest`]
//! when the answer has no meaningful equality.
//!
//! A successful write means SQLite committed, not that a subscriber has
//! received the change. Subscriptions hold the latest [`QueryState`], not a
//! history of every commit. Call [`Database::close`] to drain accepted writes
//! and release both connections.
//!
//! The optional `rca` feature connects live answers to RCA features and
//! shared readers. Ordinary database use does not enable it.
//!
//! # Typed keys and results
//!
//! Diesel's table declaration sets the shape of a lookup key. A key with two
//! parts needs a tuple, even when you plan to filter the result further.
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, prelude::*};
//! diesel::table! { bins (shelf, position) { shelf -> Integer, position -> Integer, } }
//! let bin = bins::table.find(7);
//! ```
//!
//! Ticket IDs and project IDs can both use SQLite `TEXT`. To prevent a mix-up,
//! derive `SqlType` and `QueryId` for two distinct types with `#[diesel(sqlite_type(name = "Text"))]`.
//! In `table!`, give each column its matching type. For each Rust ID, derive `AsExpression` and implement `ToSql` for that type.
//! To read the ID, derive `FromSqlRow` and implement `FromSql`. This needs no optional RCA feature.
//!
//! ```
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/database_cases/storage/ticket_lookup.rs"));
//! use rca_sqlite::diesel::{self, prelude::*};
//! use ticket_model::{ProjectId, TicketId, tickets};
//!
//! # fn save_and_find(conn: &mut SqliteConnection) -> QueryResult<TicketId> {
//! let ticket = TicketId("42".into());
//! let project = ProjectId("42".into());
//! diesel::insert_into(tickets::table)
//!     .values((tickets::id.eq(&ticket), tickets::project.eq(project)))
//!     .execute(conn)?;
//! tickets::table.filter(tickets::id.eq(ticket)).select(tickets::id).first(conn)
//! # }
//! # fn main() {}
//! ```
//!
//! A ticket filter rejects a project ID, even if both IDs contain the same text:
//!
//! ```compile_fail,E0277
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/database_cases/storage/ticket_lookup.rs"));
//! use rca_sqlite::diesel::prelude::*;
//! use ticket_model::{ProjectId, tickets};
//! # fn main() {
//! let _ = tickets::table.filter(tickets::id.eq(ProjectId("42".into())));
//! # }
//! ```
//!
//! An insert also rejects a ticket ID in the project column:
//!
//! ```compile_fail,E0277
//! # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/database_cases/storage/ticket_lookup.rs"));
//! use rca_sqlite::diesel::{self, prelude::*};
//! use ticket_model::{TicketId, tickets};
//! # fn main() {
//! let _ = diesel::insert_into(tickets::table)
//!     .values((
//!         tickets::id.eq(TicketId("42".into())),
//!         tickets::project.eq(TicketId("7".into())),
//!     ));
//! # }
//! ```
//!
//! A named selection ties its Rust fields to the selected columns. Matching
//! names alone do not make two types compatible.
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, prelude::*};
//! diesel::table! { bins (id) { id -> Integer, quantity -> Integer, } }
//! #[derive(HasQuery)]
//! #[diesel(table_name = bins)]
//! struct Summary { quantity: String }
//! ```
//!
//! A nullable SQL integer cast decodes to an optional integer, not a string.
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, prelude::*, sql_types::{Integer, Nullable, Text}};
//! fn read(conn: &mut SqliteConnection) -> QueryResult<Option<String>> {
//!     let text = Some("12.9suffix").into_sql::<Nullable<Text>>();
//!     diesel::select(text.fallible_cast::<Nullable<Integer>>()).get_result(conn)
//! }
//! ```
//!
//! Declaring a SQLite function also fixes the SQL types its callers may supply.
//!
//! ```compile_fail,E0277
//! use rca_sqlite::diesel::{self, sql_types::{Binary, Nullable, Text}};
//! #[diesel::declare_sql_function]
//! extern "SQL" {
//!     fn uuid_bytes(value: Nullable<Text>) -> Nullable<Binary>;
//! }
//! let invalid = uuid_bytes(42_i32);
//! ```

mod calendar;
mod changes;
mod connection;
mod custody;
mod database;
mod delivery;
mod error;
mod field;
mod fragment;
pub mod fts;
#[cfg(feature = "json")]
pub mod json;
mod migrations;
mod observation;
mod projection;
mod query;
#[cfg(feature = "rca")]
pub mod rca;
mod registry;
pub mod relational;
mod sections;
mod statement;
mod temporary;
mod transaction;
mod workers;
mod writer_policy;

#[doc(inline)]
pub use calendar::DateModifier;
#[doc(inline)]
pub use custody::{ReaderPolicyReceipt, ReaderPolicySlot};
#[doc(inline)]
pub use database::{Database, DatabaseBuilder, Request};
#[doc(inline)]
pub use delivery::QueryState;
/// The Diesel crate used by this library's connections, queries, and schema types.
#[doc(no_inline)]
pub use diesel;
/// The migration API that uses this library's Diesel connection.
#[doc(no_inline)]
pub use diesel_migrations;
#[doc(inline)]
pub use error::{Error, ErrorKind, Operation, ReadError, ReadResult, WriteError};
#[doc(inline)]
pub use field::{FieldReader, FieldState, LiveField, MemberReader, MemberSnapshot, MemberStatus};
#[doc(inline)]
pub use fragment::Fragment;
#[doc(inline)]
pub use observation::Observation;
#[doc(inline)]
pub use projection::{Primitive, Projection, by_key};
#[doc(inline)]
pub use query::{QueryFamily, QueryReader, ReadQuery};
#[cfg(feature = "derive")]
#[doc = include_str!("draft.md")]
#[doc(inline)]
pub use rca_macros::Draft;
#[doc(inline)]
pub use sections::{Section, Sectioned};
#[doc(inline)]
pub use statement::DatabaseStatement;
#[doc(inline)]
pub use writer_policy::WriterPolicySlot;
