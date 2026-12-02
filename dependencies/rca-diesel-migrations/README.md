# RCA Diesel migrations

Use `rca-diesel-migrations` alongside [`rca-diesel`](../rca-diesel) to run migrations on SQLite connections. The fork does not offer PostgreSQL, MySQL, or MariaDB features. This package is RCA's fork of Diesel Migrations 2.4.0, not an upstream Diesel release. See [upstream provenance](UPSTREAM.md) for the source and licences.

Enable the SQLite backend on `rca-diesel`. The migrations crate retains an empty `sqlite` feature for compatibility; it does not enable the driver. Add both packages to your application:

```toml
[dependencies]
diesel = { package = "rca-diesel", version = "0.1", features = ["sqlite"] }
diesel_migrations = { package = "rca-diesel-migrations", version = "0.1" }
```

Import the library as `diesel_migrations`. The `embed_migrations!` macro generates paths beginning with `diesel_migrations::`. If you use a different dependency key, bring that direct dependency into scope as `diesel_migrations` where you invoke the macro (for example, `use my_migrations as diesel_migrations;`).
