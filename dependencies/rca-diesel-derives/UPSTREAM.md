# Upstream provenance

`rca-diesel-derives` is RCA's fork of [`diesel_derives` 2.4.0](https://crates.io/crates/diesel_derives/2.4.0). It is not a Diesel project release.

- Archive: `diesel_derives-2.4.0.crate`, SHA-256 `90c0b085880f70a6668dd2365040f4dd07aaf6ebe9e6b8626528efcb0553a780`.
- The archive records [upstream commit `1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf`](https://github.com/diesel-rs/diesel/tree/1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf/diesel_derives). This is the archive's provenance record, not an independent Git verification.
- Licence: `MIT OR Apache-2.0`. The original [MIT](LICENSE-MIT) and [Apache](LICENSE-APACHE) licences are unchanged. The MIT notice credits Sean Griffin and the Diesel Core Team.
- [Cargo.toml.upstream](Cargo.toml.upstream) is the archive's `Cargo.toml.orig`, SHA-256 `374fc5321f89a092cd97a84e7ea1d902f40d8103cf8ddd1c40056d67b027f7e0`. The fork is based on the registry-normalised manifest, SHA-256 `bb60b0f5a0f9422ddc6aae9631fb4de0f6c1f9bfb4f79f744a8821a61fecfad3`. The archive contains no README; the [package guide](README.md) is RCA's.

## Fork changes

The Cargo package is named `rca-diesel-derives`, version `0.1.0`; the proc-macro library retains the name `diesel_derives`. The edition (2024), declared minimum Rust version (1.88.0), and empty default feature set match upstream.

The fork retains the SQLite selector and the 32-, 64-, and 128-column table settings. It renames upstream's `with-deprecated` feature to `deprecated` in the manifest, macro declarations, and tests. It still forwards to `diesel_attribute_parser/with-deprecated`; `without-deprecated` and its precedence are unchanged. The package description and keywords identify the SQLite macros, and the package uses the database category and repository link.

The fork removes the `chrono`, `mariadb`, `mysql`, `nightly`, `numeric`, `postgres`, `r2d2`, and `time` selectors. The manifest declares those exact former names for Rust's configuration checks without enabling their code or exposing them as Cargo features. SQLite value conversions belong to the driver, not the macro package.

The [macro reference](src/lib.rs) describes the SQLite fork. The [build script](build.rs) labels its optional expansion examples from the corresponding test inputs. These examples show generated tokens, not type-checked applications. The normal docs.rs build does not enable the upstream `diesel_docsrs` setting that displays them.

The [table and view](src/table.rs) and [SQL function](src/sql_function.rs) macros also emit documentation into caller crates. The fork corrects their descriptions of column selection, counting, variadic functions, and per-connection SQLite registration. The corresponding [expansion tests](src/tests/snapshots) track the emitted documentation. Snapshots for disabled backends remain upstream records, not evidence of backend support. Comments in [FromSqlRow](src/from_sql_row.rs) and [Insertable](src/insertable.rs) have also been corrected.

The fork adds `proc-macro-crate` to resolve the caller's Cargo dependency name when generating a path to the driver. This dependency runs on the compiler host; it does not add a SQLite runtime dependency to the application. The [derive wrapper](src/util.rs), [table and view macros](src/table.rs), [table compatibility macro](src/allow_tables_to_appear_in_same_query.rs), [SQL-function expansion](src/sql_function.rs), and [`auto_type` default](src/lib.rs) use this path instead of requiring an external crate named `diesel`. Paths supplied by the caller are not rewritten. The table-size diagnostics link to the upstream 2.4.x documentation rather than using the fork's package version.

A Rust keyword such as `gen` works as a dependency name. If Rust cannot use the name even as a raw identifier, as with `super`, the macro asks the caller to rename the dependency in `Cargo.toml`.
