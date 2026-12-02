# Use SQLite in an application

Add `rca-sqlite`. Import query traits from `rca_sqlite::diesel::prelude`. If Cargo renames the package, use that alias before `::diesel`.
An upstream Diesel connection has a different Rust type. Use the migration helpers from `rca_sqlite::diesel_migrations` with the same database builder.
For a test with real file semantics, use `Database::temporary()`.

## Choose how to read

| Task | Use |
| --- | --- |
| Read committed rows once | A database read. A successful write confirms the transaction committed, not that any subscriber saw it. |
| Follow one request | `observe` for distinct results, or `observe_latest` for results without an equality check. Neither delivers a history of commits. |
| Change a filter without result actions | Keep one `LiveField` and take its `reader()` once. Call `replace(&db, family.bind(filter)).await` on that same field. |
| Deliver a result as an action | Enable `rca` on **the SQLite package**. Return the effect from `QuerySlot::replace`. If `slot.apply(&update)` returns false, ignore the entire update. A queued action can outlive its query. |
| Let an RCA feature read the current selection without result actions | With the same `rca` feature, use `field.shared_reader()`. It follows replacements. |

The first poll of `LiveField::replace` starts the new selection. Old work can finish but cannot install its answer over the new selection.
Use the reader's state to distinguish a result from a registration error. Use `refresh` for the *same* selection to keep the last answer during a read.
`Observation::into_shared` follows one fixed query. The package example `crates/rca-sqlite/examples/reading_list.rs` changes a filter without a Store.

To stop a slot's subscription, return the effect from `slot.close()`. The call clears the slot immediately. The effect cancels the subscription.

## Choose specialised support only when needed

- For one non-null `Text`, `Binary`, `Integer`, or `BigInt` column with an integer primary key, use `db.observe(by_key(column, id))`.
  For nullable columns or other types, use a typed query instead. Keep existing access policies.
  For a query that switches tables, `QueryFamily::tracked` can skip writes to inactive tables. Use `QueryFamily::new` for unrestricted Diesel operations.
  `FieldReader::project` lets a child read one member without another query. Other members can still wake the reader.
- For model drafts, enable `derive`. For typed JSON fields and edits, enable `json`. `JsonFields` uses serde field names, not SQL column names.
- For full-text search, no extra feature is necessary. Use `fts::Pattern::Phrase` for literal user text. For weights or snippets on a cursor exposed by a view, supply its database with `in_schema`.
- On `WriteError::Indeterminate`, the owner stops. For a persistent database, open the same file with a new owner.
  Check the stored data before retrying. A retry can apply the same edit twice.
- To back up a live database, use SQLite's online backup API. Copying its main file can omit committed data.

In the matching repository, start with `docs/usage/sqlite.md`. Use `docs/usage/sqlite-fts.md`, `docs/usage/sqlite-json.md`, or `docs/usage/sqlite-maintenance.md` for those tasks.
