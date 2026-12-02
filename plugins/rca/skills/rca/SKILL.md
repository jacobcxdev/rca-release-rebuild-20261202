---
name: rca
description: Use when writing, testing, or reviewing Rust applications or libraries that use Rust Composable Architecture (RCA) or its standalone dependencies, sharing, persistence, and SQLite crates. Not for changes to RCA itself or for Swift TCA.
license: MIT OR Apache-2.0
---

# Build with Rust Composable Architecture

Start with the code your application builds. Find the package version in `Cargo.lock`. For a Git dependency, use the resolved commit.
For a path dependency, use the checkout. `cargo metadata --locked --format-version 1` lists each resolved package's `manifest_path`.
The [RCA repository](https://github.com/jacobcxdev/rust-composable-architecture) contains the guides and examples named here. Select the matching tag or commit.
Without a repository checkout, read the resolved crate source or run `cargo doc -p <package> --no-deps`. Use the package name, not its import alias.

## Choose an owner

| The application needs | Start here |
| --- | --- |
| State changes in one order, with effects or child features | `rca`. The host supplies the runtime. The optional `tokio` feature uses the host's existing Tokio runtime. |
| A real or test service, without a Store | `rca-dependencies`. Create a `DependencyValues`, supply the client with `set::<Key>`, and read it with `get_or_insert::<Key>`. A test override needs no runtime or feature. |
| One value shared by several owners | `rca-sharing` without a Store, or `rca::Shared` in an RCA application. A shared write does not commit Store state or save a file. |
| A value that survives restart | [Save and close a document](references/documents.md) with `rca-persistence`. |
| Rows, transactions, or a live query | [Use SQLite](references/sqlite.md) with `rca-sqlite`. A database does not require a Store or Tokio. |

Both standalone packages for services and shared values expose the same types through `rca`. Use the application's existing import.
The long-name package re-exports `rca`. Both facades have no default features. Import macros from the same package as the types.

## Write the feature

- For an action that changes state, start with `Reduce::new` or implement `Reducer`. Every reducer implements `Feature`.
- For one asynchronous response, return `Effect::future`. Capture owned inputs and the injected client before the future starts.
  For multiple responses, use `Effect::run`. If work needs current state after an await, use a direct `Feature` with a typed `Task`.
- For a new key with a live default, prefer `#[derive(DependencyKey)]` with `macros`. `#[derive(DependencyClient)]` builds a test client, not a live client or a key.
  With several child routes, prefer `StatePaths` and `ActionPaths`. Without macros, use explicit traits and paths.
- For work that must stay on one thread, use `local`. Keep the owner thread free to drive the Store.
  If a synchronous callback must return a committed result, use an independently driven Store or another boundary that permits progress. Mailbox admission is not commit.

## Bundled guides

- [Child work and completion](references/child-work.md): route an action, replace a child, cancel a task, or wait for the right acknowledgement.
- [Deterministic tests](references/testing.md): drive an effect, advance virtual time, test move-only state, or control an external client.
- [Save and close a document](references/documents.md): save the last edit before shutdown and check what a fresh document restores.
- [Use SQLite](references/sqlite.md): choose a one-time read, follow a live query, or replace a search filter.

## Repository guides and examples

In the matching RCA checkout, `docs/usage/authoring.md` helps you choose an approach, and `docs/README.md` lists all task guides.
For runnable applications, see `examples/README.md`.
