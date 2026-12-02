# Upstream provenance

`rca-diesel-migrations` is an RCA fork of [`diesel_migrations` 2.4.0](https://crates.io/crates/diesel_migrations/2.4.0) from [Diesel](https://github.com/diesel-rs/diesel). It is not a Diesel project release.

- Source archive: `diesel_migrations-2.4.0.crate`, SHA-256 `08c9f048650c19d17cbe5918afd81d21a5c1c92f5f37dd9a66846958cd81c3c0`. This matches the registry checksum in the signed RCA lockfile at `77cfd4222fac1b67485ae2e8a4e3314ac090d7fb`.
- The archive records [upstream commit `1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf`](https://github.com/diesel-rs/diesel/tree/1a1d315e42da4d8fbfd7d219a778283d3e6cdbcf/diesel_migrations), path `diesel_migrations`. This is the archive's provenance record, not an independent verification of the upstream commit.
- Licence: `MIT OR Apache-2.0`. The manifest has no `authors` field. The [MIT licence](LICENSE-MIT) credits Sean Griffin and the Diesel Core Team. Both licence files are unchanged from the archive: `LICENSE-MIT` SHA-256 `05f6aab1f9adf1e248e11a2734f9554d1220fa18f31773eb60e61cc7a283d99a`; [`LICENSE-APACHE`](LICENSE-APACHE) SHA-256 `d548bb26eee0834237e749540368a9cbbd19174fd59b0b119f1daaecb912057d`.
- [`Cargo.toml.upstream`](Cargo.toml.upstream) contains the exact bytes of the archive's `Cargo.toml.orig`, SHA-256 `8f08c5b31c9afaa73cf0026977b0788791e06a91bf5e8adaa5d4b62de6e8b4a1`. The archive's Cargo-normalised `Cargo.toml` has SHA-256 `3cc8c30d51b50b0732cb027c261b23057d0c95ca9288a3f85206df5b6f126c6d`.

## Fork changes

The package is named `rca-diesel-migrations` and uses the library name `diesel_migrations`. Its `diesel` dependency selects [`rca-diesel`](../rca-diesel) at exactly `0.1.0` so migrations use the same connection and migration traits as the RCA Diesel fork. The migrations macro and internals remain registry dependencies. The fork manifest identifies SQLite migrations in its description and keywords, points to the RCA repository, and packages the new [README](README.md), this record, and the original manifest.

In [`src/errors.rs`](src/errors.rs), the transaction-block diagnostic links to Diesel's `2.4.x` documentation instead of deriving the link from the fork's package version. This preserves the exact error message emitted by upstream 2.4.0. The other six modules retain their upstream implementation. The fork's API documentation explains directory discovery, optional down migrations, version ordering, transaction settings, and progress messages. Its examples use the public source types without upstream-only fixtures.

The archive contains no separate test, example, or benchmark targets. The fork retains edition 2024 and the upstream manifest's Rust minimum of 1.88.0. It keeps the default `diesel/std` feature forwarding and the upstream `sqlite` marker, but removes the `postgres`, `mysql`, and `mariadb` Cargo features. Select the SQLite backend on the Diesel dependency.
