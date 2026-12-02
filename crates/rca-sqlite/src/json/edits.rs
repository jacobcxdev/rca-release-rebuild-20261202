//! Inserts a value before an array element with SQLite's native functions.

use diesel::sql_types::{Json, Jsonb, Text};

#[cfg(test)]
mod tests;

#[diesel::declare_sql_function]
extern "SQL" {
    /// Inserts a JSON value at an array position and returns JSON text.
    ///
    /// Pass a path ending in an array index, such as `$.items[1]`. Unlike
    /// `json_insert`, this moves the existing element and its successors.
    /// A position past the end leaves the array unchanged. Use `[#]` to
    /// append. The value expression has the SQL type `Jsonb`. A bound Rust
    /// JSON object, boolean, or string therefore keeps its JSON type.
    /// This function requires [SQLite 3.53.0](https://sqlite.org/releaselog/3_53_0.html) or newer.
    #[sql_name = "json_array_insert"]
    fn array_insert(document: Json, path: Text, value: Jsonb) -> Json;

    /// Inserts a JSON value at an array position and returns binary JSON.
    ///
    /// This accepts a binary JSON document. The path and value follow the
    /// same rules as [`array_insert`](fn@array_insert).
    #[sql_name = "jsonb_array_insert"]
    fn array_insert_binary(document: Jsonb, path: Text, value: Jsonb) -> Jsonb;
}
