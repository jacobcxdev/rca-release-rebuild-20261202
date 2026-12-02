# rca-diesel-derives

This package provides the procedural macros for [RCA's Diesel fork](../rca-diesel).
Use the macros re-exported by the driver. Applications do not need a direct
dependency on this package.

The driver selects SQLite support and table column limits. Its `deprecated`
feature enables compatibility with deprecated Diesel attributes; the separate
`without-deprecated` setting takes precedence if both are enabled. This fork
does not offer server backends or nightly macro diagnostics.

Applications using `rca-sqlite` can import `rca_sqlite::diesel`. If you use
the SQLite driver directly, enable its `sqlite` feature:

```toml
[dependencies]
diesel = { package = "rca-diesel", version = "0.1", features = ["sqlite"] }
```

Import its macros from `diesel`. Avoid choosing `rca_diesel` as an explicit
alias: the macro resolver cannot distinguish it from the unaliased package
`rca-diesel`, whose library is named `diesel`.

RCA maintains this fork of `diesel_derives` 2.4.0. It is not a Diesel project
release. See [UPSTREAM.md](UPSTREAM.md) for the source, changes, and licences.
