# Timer policy contracts

These tests build timer policies with a reducer, effects, and a virtual clock. They check which output the caller sees at each deadline. They do not measure how accurately an operating system schedules a timer.

- [Trailing debounce](common.rs) replaces a pending output. Inputs at zero and three seconds produce only the second value at seven seconds. A new input then starts its own four-second wait.
- [Trailing throttle](throttle_common.rs) keeps a planned deadline. A late wake must not shift subsequent windows. A reset must cancel pending work.
- [Leading debounce](leading_common.rs) checks immediate delivery and the inclusive boundary between windows. A reset must clear the previous window.

Each control changes one rule. An isolated child process must fail with the expected diagnostic. A timeout, unrelated failure or oversized diagnostic does not count.

Run the tests from the repository root with a process deadline. On macOS, use the [Cargo memory guard](../../../CONTRIBUTING.md#build-memory-safety).

```sh
cargo test --locked --manifest-path tests/runtime-contracts/timers/candidate/Cargo.toml
```
