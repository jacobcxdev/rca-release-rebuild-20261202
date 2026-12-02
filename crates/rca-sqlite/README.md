# rca-sqlite

Use [Diesel](https://diesel.rs/guides/getting-started) to read and write a local SQLite file from async Rust.
Your application owns the schema, migrations, and queries. You do not need an RCA Store or Tokio.

Add `rca-sqlite` to your application's `Cargo.toml`:

```toml
[dependencies]
rca-sqlite = "0.1"
```

Import query traits from `rca_sqlite::diesel::prelude`. This path uses the same Diesel types as the database connection.
Start with the [reading list](examples/reading_list.rs) to watch a committed edit and switch filters.
For the run command, schema macros, and migrations, see [Add SQLite to an application](../../docs/usage/sqlite.md#add-sqlite-to-an-application).

Use your existing executor to await database operations. Callbacks use ordinary synchronous Diesel queries on database workers.
A successful `db.write(...).await` means that SQLite committed the transaction.
It does not mean that a subscriber received the new rows.
Use `db.close().await` to wait for this owner's accepted writes and release its connections.
Other owners of the same file stay open.

For live query results, use `observe` to skip equal answers or `observe_latest` for answers without equality.
Neither delivers a history of every commit. For optional RCA integration, enable the `rca` feature **on this package**.

To [watch one field by primary key](../../docs/usage/sqlite.md#watch-one-field-by-primary-key), pass `by_key(column, id)` to `observe`.
The column must be a non-null `Text`, `Binary`, `Integer`, or `BigInt`. The table must have a single `Integer` or `BigInt` primary key.
A missing row gives you `None`. This request works with ordinary connection setup.
For other columns or keys, use a `QueryFamily` or an application `Request`.
If a live query chooses a table at run time, use a [tracked query family](../../docs/usage/sqlite.md#watch-a-query-that-changes-which-tables-it-reads).

Use the [SQLite guide](../../docs/usage/sqlite.md) to run migrations, model an editable row, or replace a live query. The optional `derive` feature generates an insertable draft from a read model. Use handwritten Diesel types if the two shapes differ.

For fields inside a JSON document, enable `json` and follow the [JSON guide](../../docs/usage/sqlite-json.md). To inspect an installed schema or back up a live database, see [SQLite maintenance](../../docs/usage/sqlite-maintenance.md). Neither task requires a Store.

The observation logic adapts database regions from [GRDB](https://github.com/groue/GRDB.swift). This crate includes its [MIT licence](LICENSE-GRDB).
The query library, its derives, and the migration library are RCA forks of Diesel. They keep the upstream MIT and Apache-2.0 licences.
