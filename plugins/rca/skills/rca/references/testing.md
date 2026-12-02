# Deterministic tests

Enable `test-util` on the `rca` dev-dependency for `TestStore` and `DeterministicRuntime`. Use `TestStore::new` for state with independent, comparable clones. For move-only state, use `TestStore::projected` with an owned snapshot.
A cloned `Arc<Mutex<_>>` still sees later mutations. It is not a snapshot.
For owner-thread tests, import `rca_test::local::TestStore` from `rca-test` with its `local` feature.

Exercise the same reducer or feature as the application. Supply a controlled client with `TestStore::builder(...).with_dependency::<Key>(client)`.
For a client that waits for the test to supply a response, add `rca-test` as a dev-dependency. It exports `controlled_future` for one response and `controlled_stream` for several.
For deadlines, use the test clock. Use `with_clock_dependency` for a client that needs the same clock.

1. Send the external input. Use `send_with` to describe the expected state change.
2. Release the pending client result or advance virtual time. A sleep does not establish that work started.
3. Receive what the feature produced. Use `receive_with` for an effect's action and state change, or `receive` for an unchanged snapshot.
   Sending a fabricated success action bypasses the effect and its routing.
4. For typed work, match its actual operation: `receive_update` for state updates or `receive_output` for declared outputs.
5. End long-lived work through the application. Then call `store.finish().await?` to detect unasserted transactions and unfinished work.

For example, this test sends `Start`. Only the feature can produce `Response`:

```rust
let mut store = TestStore::new(State::Idle, Feature);
let _start = store
    .send_with(Action::Start, |state| *state = State::Started)
    .await?;
let _response = store
    .receive_with(
        |action| *action == Action::Response,
        |state| *state = State::Responded,
    )
    .await?;
store.finish().await?;
```

The complete example, including the reducer, is in `crates/rca-test/tests/test_store.rs` in the matching revision.

To test an old reply already in the mailbox, use a real `Store` with a `DeterministicRuntime`:

1. Keep the original child's effect sender. Queue a same-ID replacement with `try_send` without driving the Store.
2. Poll a send from the old sender once. With space in the mailbox, it queues the reply behind the replacement and waits for commit.
3. Drive the Store. Check that the replacement commits, the old send reports cancellation, and the replacement state stays unchanged.

If you wait for replacement to commit before the old send, the Store can reject it before admission.
The regression in `crates/rca-test/tests/shared_keyed_composition.rs` also routes a new action from the root to the replacement.
To test the replacement's own effect, deliver a distinct result through its own sender.

For the other typed operations, see `docs/usage/testing.md`.
For progress, replacement, and a move-only result without a live service, see `examples/composition/docs/uploader.md`.
