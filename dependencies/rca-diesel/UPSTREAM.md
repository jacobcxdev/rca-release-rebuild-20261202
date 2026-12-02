# Upstream provenance

`rca-diesel` is RCA's fork of [Diesel 2.4.0](https://crates.io/crates/diesel/2.4.0).
It is not a Diesel project release. Credit to the upstream authors does not imply
that they maintain or endorse this fork.

- Archive: `diesel-2.4.0.crate`, SHA-256 `9824c36a57a17ece4c8883baed41dc3eb81b2b949364c174750acc462e19b5ec`.
- The archive records [upstream commit `1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf`](https://github.com/diesel-rs/diesel/tree/1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf/diesel). This is the archive's provenance record, not an independent Git verification.
- Licence: `MIT OR Apache-2.0`. The original [MIT](LICENSE-MIT) and [Apache](LICENSE-APACHE) licences are unchanged. The MIT notice credits Sean Griffin and the Diesel Core Team. The published upstream manifest has no `authors` field.
- [Cargo.toml.upstream](Cargo.toml.upstream) is an exact copy of the archive's `Cargo.toml.orig`, SHA-256 `eb5bd0f1c166dee32c604fc5cc984a66fb9b64419177e2ae1f435442ad4c3d15`. The fork manifest derives from the registry-normalised manifest, which has no development dependency on the unpublished `diesel_test_helper`.

## Fork changes

The fork uses package name `rca-diesel`, version `0.1.0`, and library name
`diesel`. It retains upstream's edition 2024, declared Rust 1.88.0 minimum,
and default behaviour. The dependency named
`diesel_derives` selects `rca-diesel-derives` at exactly `0.1.0`.
The [README](README.md) describes the RCA fork; Diesel's
[original README](https://docs.rs/crate/diesel/2.4.0/source/README.md)
describes the upstream project.

The Cargo manifest exposes SQLite rather than upstream's full set of database
backends. It retains SQLite `RETURNING`, JSON, `time`, and decimal numeric
conversions, fixed table sizes, deprecated-API controls, and backend inspection.
The native and WebAssembly SQLite bindings remain target-specific; RCA qualifies
`rca-sqlite` on native targets with the standard library. The manifest omits
server clients and their type adapters, connection pooling, `chrono`, upstream's
no-std backend and custom table-size configuration, and nightly and sanitiser
features. Its named `check-cfg` entries describe dormant conditions in the
upstream source without making them selectable features or disabling warnings.

The fork calls upstream's `with-deprecated` feature `deprecated`. The driver
enables it by default and forwards it to the derive package. The source conditions
use the new name. As in upstream Diesel, `without-deprecated` takes precedence.

Three upstream Rust files implement the SQLite query-builder operations:

- [AST passes](src/query_builder/ast_pass.rs): `push_sqlite_identifier` writes one quoted identifier during SQL rendering; `push_sqlite_text` binds a borrowed string as SQLite TEXT. Both preserve the other query-builder passes. Custom serializers still use `push_bind_param` and propagate their own errors.
- [SQLite query builder](src/sqlite/query_builder/mod.rs): both identifier APIs use the same backtick-quoting implementation.
- [SQLite bind collector](src/sqlite/connection/bind_collector.rs): the text visitor records a borrowed string and its SQLite storage class without allocating a replacement string.

The [crate root](src/lib.rs) also describes this fork's SQLite features and
directs support requests to RCA.

The fork documents SQLite's [type mappings](src/sql_types/mod.rs),
[connection settings](src/sqlite/connection/db_config.rs), and
[statement-cache keys](src/query_builder/query_id.rs). The retained server
backend source describes upstream Diesel, not additional fork features.

The [SQLite visitor test](tests/sqlite_ast_pass.rs) compares both APIs across
SQL rendering, bind collection, debug binds, bind count, cacheability, and
no-op detection. Only this external test needs Diesel's backend-inspection feature.
The archive does not include the full Diesel development workspace or its test helpers.
Its upstream unit tests and doctests need those fixtures; a packaged-caller
test is not a substitute for running that upstream suite.

Types from `rca-diesel` and the registry package `diesel` are distinct even
when their definitions match. Use `rca-diesel-migrations` with this fork.
Third-party adapters tied to registry Diesel do not automatically acquire
RCA's connection types or query traits.

## When to return to upstream Diesel

Two changes matter to RCA: the SQLite visitor operations above and
[macros that work through a re-export](../rca-diesel-derives/UPSTREAM.md).
The [migrations package](../rca-diesel-migrations/UPSTREAM.md) must use the same driver as the application.

When released upstream packages cover both needs, switch RCA's dependencies and keep its public imports.
Run the visitor tests and the [packaged application](../../tests/downstream-sqlite-dsl) without a direct Diesel dependency.
Check the dependency graph for a second driver. Run the affected coverage and performance checks before removing the forks.
