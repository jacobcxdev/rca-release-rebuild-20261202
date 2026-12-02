# rca-diesel

Rust Composable Architecture (RCA) maintains this fork of Diesel 2.4.0.
It is not a Diesel project release. The original licences and attribution
remain intact; see [UPSTREAM.md](UPSTREAM.md) for the source and changes.

If you use `rca-sqlite`, import `rca_sqlite::diesel`. Its queries, connections,
and migrations use the same driver. You do not need another Cargo dependency.
To use the driver directly without `rca-sqlite`, give it the name `diesel`:

```toml
[dependencies]
diesel = { package = "rca-diesel", version = "0.1", features = ["sqlite"] }
```

If you explicitly name this direct dependency `rca_diesel`, put `extern crate rca_diesel as diesel;` at your crate root.
Diesel's schema macros can then resolve `::diesel`. The `diesel` dependency name shown above needs no extra declaration.

The same rule applies when your only dependency re-exports the driver's items at its root.
For example, use `extern crate app_db as diesel;` for a library named `app_db`.
An ordinary `use` alias does not provide the absolute crate path in generated schema modules.
Apps that use `rca_sqlite::diesel` directly do not need either declaration.

The two added SQLite query-builder operations keep borrowed text parameters separate
from quoted identifiers. They do not bypass SQLite's preparation or permissions.

SQLite is the only database backend in this fork. `rca-sqlite` enables SQLite
and its `RETURNING` clauses and can opt into JSON support. It supports native
targets with the standard library. The driver also retains Diesel's optional
SQLite `time` and `numeric` conversions and its 32-, 64-, and 128-column table
settings. These are driver options, not additional RCA platform guarantees.
To inspect the query-builder passes directly, the driver's visitor test enables
`i-implement-a-third-party-backend-and-opt-into-breaking-changes`; applications
do not need this feature.

For the original library, including PostgreSQL and MySQL support, see
[Diesel 2.4.0](https://crates.io/crates/diesel/2.4.0). Its types are distinct
from the RCA driver's. Both packages are licensed under [MIT](LICENSE-MIT) or
[Apache-2.0](LICENSE-APACHE).
