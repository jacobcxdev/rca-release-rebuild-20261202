# RCA dependencies

Use typed dependencies in a Rust application without adding a Store or an async runtime.
Each environment owns its values. No global setting selects a dependency.

```rust
use rca_dependencies::{DependencyKey, DependencyValues};

struct RetryLimit;

impl DependencyKey for RetryLimit {
    type Value = usize;

    fn live_value() -> usize { 3 }
}

let mut values = DependencyValues::new();
let mut customised = values.overriding::<RetryLimit>(5);
assert_eq!(*customised.get_or_insert::<RetryLimit>(), 5);
assert_eq!(*values.get_or_insert::<RetryLimit>(), 3);
```

Add `rca-dependencies` to use this crate on its own. RCA also exports the same types from `rca`.
The optional `macros` feature adds the `DependencyKey` and `DependencyClient` derives.
The optional `test-util` feature adds seeded random bytes for tests.

See the [API reference](https://docs.rs/rca-dependencies) for default policies, scoped overrides, and testing.
