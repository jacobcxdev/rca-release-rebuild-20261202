# rca-macros

Import each macro from the crate whose types you use:

- **Application logic:** enable `macros` on [`rca`](../rca/README.md) for
  reducer composition, typed paths, enum case descriptions, dependency keys,
  client test values, and snapshots. A simple reducer needs no macro.
- **Dependencies without a Store:** enable `macros` on
  [`rca-dependencies`](../rca-dependencies/README.md) for dependency keys and client test values.
- **SQLite models:** enable `derive` on [`rca-sqlite`](../rca-sqlite/README.md)
  for `rca_sqlite::Draft`, which [generates a type for inserts and updates](../../docs/usage/sqlite.md#model-a-row-for-editing).
  Enable `json` for `rca_sqlite::json::JsonFields`, which
  [names the fields you can select in a JSON document](../../docs/usage/sqlite-json.md).

See [when to use a macro](../../docs/usage/authoring.md#macros-are-optional).
Read the [API reference](https://docs.rs/rca-macros).
