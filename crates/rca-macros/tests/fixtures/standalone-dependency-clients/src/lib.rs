//! Uses dependency keys and clients without depending on the RCA runtime.

use services::{DependencyClient, DependencyKey};
use std::sync::Arc;

/// Supplies a number through an overridable endpoint.
#[derive(DependencyClient)]
struct Numbers {
    /// Returns a known value in tests.
    #[dependency(test = Arc::new(|| 7))]
    read: Arc<dyn Fn() -> u32 + Send + Sync>,
}

/// Selects different endpoints for live and test contexts.
#[derive(DependencyKey)]
#[dependency(value = Numbers, live = Numbers { read: Arc::new(|| 23) }, test = Numbers::test_value())]
struct NumberKey;

/// Reads the endpoint through the standalone package's own key trait.
pub fn read_number(policy: services::DependencyDefaultPolicy) -> u32 {
    let mut values = services::DependencyValues::for_policy(policy);
    (values.get_or_insert::<NumberKey>().read)()
}

#[cfg(test)]
mod tests {
    use super::*;
    use services::DependencyDefaultPolicy::{Live, Test};

    #[test]
    fn renamed_package_resolves_both_derives_without_a_store() {
        assert_eq!(read_number(Live), 23);
        assert_eq!(read_number(Test), 7);
    }
}
