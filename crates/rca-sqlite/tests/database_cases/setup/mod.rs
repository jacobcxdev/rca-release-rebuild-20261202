//! Installs, migrates, and configures databases on the reader and writer.

mod collations;
mod function_callbacks;
mod installed;
mod migration_errors;
mod named_migrations;
mod ordered_setup;
mod reader_policy;
mod redacted_trace;
mod temp_schema;
mod temp_schema_failure;
