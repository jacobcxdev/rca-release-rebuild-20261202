// Modified for Rust Composable Architecture; see UPSTREAM.md.

// Built-in Lints
// Clippy lints
#![allow(clippy::needless_pass_by_value, clippy::map_unwrap_or)]
#![warn(
    missing_docs,
    clippy::mut_mut,
    clippy::non_ascii_literal,
    clippy::similar_names,
    clippy::unicode_not_nfc,
    clippy::if_not_else,
    clippy::items_after_statements,
    clippy::used_underscore_binding,
    missing_copy_implementations
)]
//! Runs versioned migrations on SQLite connections from RCA's Diesel fork.
//!
//! [`MigrationHarness::run_pending_migrations`] skips recorded versions and applies the
//! remaining migrations in ascending version order. Give each migration a unique version.
//! Earlier migrations stay applied if a later one fails, unless the caller wraps the run
//! in an outer transaction.
//!
//! A file migration is a directory named `{version}_{migration_name}` with an `up.sql`
//! script. Add `down.sql` if the migration must support reverting. A zero-padded
//! timestamp is a convenient version because versions are compared as text.
//!
//! Choose a source to match how you deliver your migrations:
//!
//! - [`FileBasedMigrations::from_path`] reads a named directory at runtime.
//!   [`FileBasedMigrations::find_migrations_directory`] searches the current directory
//!   and its parents for a directory named `migrations`.
//! - [`embed_migrations!`] includes SQL migrations in the application at compile time.
//! - [`RustMigrationSource`] registers functions that operate on a chosen connection type.
//! - [`CombinedMigrationSource`] combines sources that implement `Send + Sync`, such
//!   as embedded and file-based migrations.
//!
//! ## Transactions
//!
//! By default, the connection harness runs each migration and its version update
//! in one transaction. A failure rolls back that migration's database changes;
//! it cannot roll back external effects performed by a Rust callback.
//!
//! You can disable this behaviour on a per-migration basis. For file-based migrations,
//! add a `metadata.toml` file to the migration folder with `run_in_transaction = false`.
//! This disables the harness's transaction, not any transaction opened by the caller.
//! See [`FileBasedMigrations`] for an example.
//!
//! For Rust-based migrations, call [`RustMigration::without_transaction`] on the builder,
//! or return `false` from [`TypedMigration::run_in_transaction`] when implementing the
//! trait directly.

mod combined_migrations;
mod embedded_migrations;
mod errors;
mod file_based_migrations;
mod migration_harness;
mod rust_migrations;

pub use self::embedded_migrations::EmbeddedMigrations;
pub use self::file_based_migrations::FileBasedMigrations;
pub use self::migration_harness::{HarnessWithOutput, MigrationHarness};
pub use self::rust_migrations::{RustMigration, RustMigrationSource, TypedMigration};
pub use combined_migrations::CombinedMigrationSource;
pub use migrations_macros::embed_migrations;

#[doc(hidden)]
pub use crate::embedded_migrations::{EmbeddedMigration, EmbeddedName};
#[doc(hidden)]
pub use crate::errors::MigrationError;
#[doc(hidden)]
pub use crate::file_based_migrations::TomlMetadataWrapper;
