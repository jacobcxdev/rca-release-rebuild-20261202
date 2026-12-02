# RCA examples

Start with the counter. Then choose the example that answers your next question.
Each application runs without a network service.

On macOS, run the commands through the [Cargo memory guard](../CONTRIBUTING.md#build-memory-safety).
Pass the arguments after `cargo` to the guard after `--`, as in the [counter quick start](../README.md#quick-start).

| Application | What to look for | How to run it from the repository root |
| --- | --- | --- |
| [Counter](counter/src/main.rs) | Send one action, read the committed value, and shut down the Store. | `cargo run --manifest-path examples/counter/Cargo.toml` |
| [Search](search/src/main.rs) | Inject a search client. Replace an earlier request when the query changes. | `cargo run --manifest-path examples/search/Cargo.toml` |
| [Timer](timer/src/main.rs) | Observe ticks and wait for cancellation. The test advances a clock without waiting for real time. | `cargo run --manifest-path examples/timer/Cargo.toml` |
| [Search with child features](composition/src/main.rs) | Observe one row. Removing the row ends its observation. Compare [handwritten and generated composition](composition/src/lib.rs). | `cargo run -p rca-example-composition` |
| [Persistent counter](persistent-counter/README.md) | Save a value to a file. Start the application again and read the saved value. | Use the linked instructions with a file you can replace. |
| [SQLite reading list](../crates/rca-sqlite/examples/reading_list.rs) | Watch unread books. Finish a book, then switch the same reader to finished books. No Store is needed. | `cargo run --locked -p rca-sqlite --example reading_list` |

The counter, timer, and both search applications exit without printing on success.
The reading list prints the unread titles before and after the write, then the finished titles.

To check the simple counter, run the program itself. It checks the committed value before shutdown.
For search, timer, child features, and the reading list, replace `cargo run` with `cargo test` in the same command.
The persistent counter has [separate restart and error tests](persistent-counter/README.md#tests).

## Worked recipes

These four programs share one Cargo package. To run one, replace `NAME` with its target from the table:

```sh
cargo run -p rca-example-composition --example NAME
```

Use `cargo test -p rca-example-composition --example NAME` to run the tests for that recipe.

| If you need to… | Guide | Target |
| --- | --- | --- |
| Replace one search without cancelling another | [Named search tasks](composition/docs/named-operations.md) | `named_operations` |
| Send a reply to the child that made the request | [Child authorisation](composition/docs/authorisation.md) | `authorisation` |
| Keep test history without keeping a live resource | [Owned importer](composition/docs/owned-importer.md) | `owned_importer` |
| Report progress and reject a result from a replaced worker | [Uploader](composition/docs/uploader.md) | `uploader` |

Three further guides walk through integration tests instead of separate applications:

- [Group refresh](../docs/usage/refresh-all.md): send to a fixed list of recipients, even when one mailbox is full.
- [Session changes](../docs/usage/session-refresh.md): decide whether a task uses its original client or the current service.
- [Document restoration](../docs/usage/staged-restoration.md): restore a document and its selected page together.

## Where to go next

Some tasks are easier to learn from a test. A test can control time or stop a worker at a point that a live program cannot predict.

| Task | Where to start |
| --- | --- |
| Write a `Feature` directly instead of returning an effect from a `Reducer` | Start with `SearchFeature::update` in [named search tasks](composition/docs/named-operations.md). It starts two independent tasks for each query. |
| Keep a resource on one thread | Follow the [owner-thread worker](../docs/usage/structural-features.md#keep-thread-affine-work-on-its-owner). Its test keeps an `Rc` across a wait and replaces the worker. |
| Delay a request until the user stops typing | Follow [debounce and throttle](../docs/usage/debounce-throttle.md). The tests advance time and distinguish starting a request from receiving its result. |
| Use dependencies or shared values without a Store | Compare the [standalone dependency consumer](../tests/downstream-dependencies/src/main.rs) and [standalone sharing consumer](../tests/downstream-sharing/src/main.rs). |
| Inspect state changes without changing application behaviour | Choose a [diagnostic](../docs/usage/diagnostics.md). The guide links each tool to its tests. |

For more tasks, including [recursive jobs](../docs/usage/recursive-jobs.md) and [SQLite full-text search](../docs/usage/sqlite-fts.md), see the [guide index](../docs/README.md#guides-by-task).
