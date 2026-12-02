# Measure SQLite commit and delivery costs

These workloads measure how long a writer, a fresh reader, and live subscribers wait for the same commit.
Each case updates a document in a temporary SQLite file 32 times.
The writer uses write-ahead logging (WAL) and `synchronous=FULL`.
The workload checks the result bytes outside the timed intervals.
A separate rusqlite connection checks the final contents of all 128 documents.

## Run a case

From the repository root on macOS, use the [Cargo memory guard](../../../CONTRIBUTING.md#build-memory-safety) with a new receipt path:

```sh
python3 scripts/guard_cargo_memory.py --receipt target/sqlite-bench-memory.json -- \
  bench --locked -p rca-sqlite --bench live_query_costs -- overlap
```

On an isolated Linux host with a memory limit, run:

```sh
rustup run 1.100.1 cargo bench --locked -p rca-sqlite --bench live_query_costs -- overlap
```

To run all cases, replace `overlap` with `all`.
The executable also accepts one case name directly. With no argument or with `--test`, it checks one write and one delivery.

| Case | Work per commit |
| --- | --- |
| `no-observers` | The writer updates one 256-byte document. A fresh reader reads it. |
| `one` | One subscriber also reads the changed document. |
| `identical-unread` | 32 subscribers share one request. All check the initial answer. Only the first reads each change. The others wait until the last commit to call `next()`. |
| `selective` | 32 distinct requests each select one document. Only one answer changes. |
| `overlap` | 32 distinct requests select the same document. All 32 answers change. |
| `long-payload` | One subscriber reads a 64 KiB document. |
| `full-page` | One request joins and orders 128 documents. The changed row comes last. |
| `churn` | One subscriber registers before each write. The workload drops the subscription after delivery. |

## Read the results

Each `sample` line gives elapsed nanoseconds from the same start:

- `ack_ns`: the writer receives the result of its committed write.
- `reader_ns`: a fresh read returns the new bytes. The caller submits this read after acknowledgement.
- `first_receipt_ns` and `last_receipt_ns`: the first and last required calls to `next()` return the changed rows.

The fresh read does not wait for every subscriber. The first subscriber starts to wait before the write.
In the overlap case, one caller consumes the 32 results in registration order. A dash means no subscriber.

The `counts` line reports live query fetches, equal and different comparisons, and actual changed deliveries.
Fetches include registration but exclude the separate fresh read.
The peak payload count covers the row bytes in complete live answers, not total process memory.
Registration, caller drop, and final payload release times are totals for the case.
The last two start at the same point. Do not add them: final payload release includes the time spent dropping the subscriptions.
The database can combine refreshes, and released queries need not finish another pass.
The callback counts do not identify an internal invalidation pass.

For a code comparison, run the same case on each revision in alternating order.
Use the same toolchain and durability settings. Compare the full distributions, not just writer times.
