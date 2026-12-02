# Changelog

This file records notable changes to RCA.

## 0.1.0

RCA adds a Store, feature composition, and testing tools to the snapshot-only preview.
The application owns its runtime, external services, and user interface.

### Upgrade from 0.0.1

- For a registry dependency, change the version requirement for `rca` or `rust-composable-architecture` from `0.0.1` to `0.1`.
- For a local path dependency, replace `rca/` with `crates/rca/`, or `rust-composable-architecture/` with `crates/rust-composable-architecture/`, relative to the repository root.
- Both package names expose the same API at the same version. Existing `Snapshot` imports, manual implementations, and built-in projections still work.
  RCA did not deprecate, replace, or remove any preview API.
- If your project pins Rust 1.100.0, update the pin to at least 1.100.1 before you use RCA 0.1.0.
  RCA still uses Rust edition 2024.
- Neither package enables features by default. The [optional features](docs/support.md#features) are `tokio`, `test-util`, `local`, `macros`, `diagnostics`, and `futures-stream`.
  Persistence and SQLite are separate dependencies, not features of either package.

### State, effects, and observation

- A [Store](docs/usage/runtime.md) processes one state change at a time. Action-based reducers implement `Feature` automatically and use the same Store and TestStore constructors.
  Reducers return effects. Features can also start typed tasks that read or update state after the originating transaction commits.
- Effects can run concurrently, in sequence, or on a clock. Cancellation can end a group of related tasks or replace older work.
  A named operation can report its status, capture its current work for a wait, or request cancellation.
- A bounded queue separates [admission, commit, and completion](docs/usage/receipt-lifetimes.md).
  `try_send` returns a receipt at admission or returns the unsent action on rejection. `send(...).await` waits for commit.
  The resulting `ActionTask::finish` waits for the action and the descendant work that RCA tracks. Failed and cancelled work also counts as finished.
- Ordered reads return the selected state at the request's position in the queue. [Observations](docs/usage/runtime.md#observation) publish the initial selection and then the latest one.
  Callers can suppress equal values, wait for a predicate, register a one-shot change callback, or use the optional `Stream` interface.
  Slow observers can miss intermediate values. Sender completion does not acknowledge an independent consumer.
- The host can supply a runtime, use an existing Tokio runtime, or drive a [local Store](docs/usage/local-composition.md) for non-`Send` work.
  Shutdown cancels pending effects. `shutdown_into_state` can return the final state without cloning it. Neither operation proves that external cleanup finished.

### Composition, dependencies, and sharing

- [Typed paths](docs/usage/composition.md) route actions and state through required, optional, enum-case, and keyed children.
  `KeyedState` preserves identity across reordering. Removal ends that lifetime. Reinserting the same ID starts a new lifetime.
  `observe_ordered_ids` watches membership and order without rescanning IDs after child-only edits.
- Scoped Store handles can send to, read, and observe one child. Presentation and dismissal respect the captured child identity.
  Ephemeral state needs no child reducer. [Stacks](docs/usage/recursive-jobs.md) can remove one entry and all entries after it.
- [Mounted features](docs/usage/structural-features.md) own their tasks. Replacement prevents old handles from updating the new child.
  Typed command ports accept input, gates control admission, and outputs pass values to ancestor handlers.
  Features can react to initial or changed state, transfer a removed child's state, or fold contributions in order across a mounted subtree.
- [Typed dependencies](docs/usage/dependencies.md) supply replaceable clients and clocks, with overrides for one Store or reducer scope.
  [Shared values](docs/usage/shared-state.md) support read-only handles, projections, and keyed caches for a session.
  Libraries can import the same types from `rca-dependencies` or `rca-sharing` without a Store.

### Persistence and SQLite

- [`rca-persistence`](docs/usage/persistence.md) adds documents with explicit codecs, backends, and save receipts.
  Codecs can reuse owned buffers without changing the stored format. The optional `file` feature adds a native Tokio file backend.
  A successful save receipt acknowledges the backend result, not survival of power loss.
- A revision-aware shared document can reject a conflicting write and retain local edits for the application to resolve.
  This requires a backend that can compare and write in one operation. The supplied file backend does not provide that guarantee.
- [`rca-sqlite`](docs/usage/sqlite.md) bundles SQLite for native applications. It runs transactions, snapshot reads, migrations, and live queries without a Store or Tokio.
  The application imports queries and migrations from `rca_sqlite::diesel` and `rca_sqlite::diesel_migrations`. Their types differ from upstream Diesel's types.
- [Relational helpers](crates/rca-sqlite/src/relational.rs) support composite-key matches, rows supplied by the caller, and typed common table expressions.
  `Fragment` combines trusted SQL with typed expressions and bound values. A temporary database gives each test its own file.
- A successful database write means SQLite committed. A fresh read sees that commit or a later one. Live subscribers receive the latest answer independently.
  Equal requests can share a query evaluation. A `LiveField` reader can follow a replacement query.
  Optional change tracking on dedicated connections can skip queries unaffected by a write.
- The SQLite `rca` feature delivers results as actions or exposes them through a read-only shared handle.
  `QuerySlot::apply` rejects results from an old subscription after replacement. A database commit does not acknowledge a result action in the Store.
- [Ranked full-text search](docs/usage/sqlite-fts.md) needs no extra feature.
  The `derive` feature generates draft models. The `json` feature adds [typed JSON and JSONB queries and edits](docs/usage/sqlite-json.md).

### Testing and diagnostics

- [`TestStore`](docs/usage/testing.md) uses the production Store engine with deterministic scheduling and a clock controlled by the test.
  Tests can assert every transaction or focus on selected changes and report omissions. Controlled futures, streams, and gates stand in for external clients.
- Tests can compare independent, owned snapshots without cloning the whole state.
  `Snapshot` now also covers `MonotonicInstant` and ordered pairs of IDs and values from `KeyedState`. The optional derive generates snapshot projections.
- Scoped issue reporting needs no extra feature. The [`diagnostics` feature](docs/usage/diagnostics.md) adds change tracing and lifecycle callbacks.
  Reducer change traces require debug assertions. Lifecycle callbacks also run in release builds.

### Authoring and tools

- Optional macros generate dependency declarations, typed paths, reducer composition, snapshots, and enum case descriptions.
  [Headless examples](examples/README.md) and [task guides](docs/README.md#guides-by-task) show how to use the APIs without a UI framework.
- The [application and contributor skills](docs/README.md#use-rca-with-a-coding-agent) ship separately or together in an optional, version-matched Codex plugin.
  The plugin comes from the repository, not crates.io. It adds no application dependency.
- The [support policy](docs/support.md#targets) defines native checks for Linux on Arm and x86-64, Apple silicon macOS, and x86-64 Windows.
  Intel macOS and the experimental minimal WebAssembly target have compile-only checks. RCA requires the Rust standard library.
- RCA maintains its own forks of the [channel and notification libraries](dependencies/rca-async-channel/UPSTREAM.md) and the [SQLite driver and its macros](dependencies/rca-diesel/UPSTREAM.md).
  These packages have RCA names and versions. They are not upstream releases.
- [Qualification](docs/development/qualification.md) adds compiler-contract, property, runtime, and concurrency tests, feature combinations, and packaged-consumer checks.
  It defines workload-specific performance and executable-production coverage requirements. The first full runtime release must pass the fixed budgets. Its published version supplies the reference for later regression checks.

## 0.0.1

The 27 November 2026 preview introduced `Snapshot` through both package names: `rca` and
`rust-composable-architecture`. The long name re-exports the same trait. The preview did not include a Store.
