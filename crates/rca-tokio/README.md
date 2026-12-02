# rca-tokio

`TokioRuntime` runs RCA work on a Tokio runtime that your application owns.
Enable `tokio` on [`rca`](../rca/README.md) to import the adapter as `rca::TokioRuntime`.
Enable Tokio's timer driver before calling `TokioRuntime::current()`.
The adapter does not start another runtime. On a current-thread runtime, scheduled
Store work runs while the host drives the runtime with `Runtime::block_on`.

See the [counter example](../../examples/counter/src/main.rs).
Read the [API reference](https://docs.rs/rca-tokio).
