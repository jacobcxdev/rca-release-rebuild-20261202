//! Checks dependency defaults and overrides using only the standalone crate.

use services::{DependencyKey, DependencyValues};

/// Supplies the number of attempts allowed for one operation.
#[derive(DependencyKey)]
#[dependency(value = u8, live = 3, test = 1)]
struct AttemptLimit;

fn main() {
    let mut values = DependencyValues::new();
    assert_eq!(*values.get_or_insert::<AttemptLimit>(), 3);
    values.set::<AttemptLimit>(5);
    assert_eq!(*values.get_or_insert::<AttemptLimit>(), 5);
    assert_eq!(AttemptLimit::test_value(), 1);
}
