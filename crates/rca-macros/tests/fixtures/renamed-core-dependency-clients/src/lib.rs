//! Exercises dependency derives with separately renamed core and macro dependencies.

use renamed_core::DependencyKey as _;
use renamed_macros::{DependencyClient, DependencyKey};
use std::sync::Arc;

/// Combines an ordinary member with explicit and unimplemented callbacks.
#[derive(DependencyClient)]
pub struct Client {
    /// Distinguishes this direct-core consumer from the facade consumer.
    #[dependency(member = String::from("renamed core"))]
    pub label: String,
    /// Returns its input as a typed error.
    #[dependency(test = Arc::new(Err))]
    pub error: Arc<dyn Fn(String) -> Result<(), String> + Send + Sync>,
    /// Requires an explicit override before use.
    pub call: Arc<dyn Fn() + Send + Sync>,
}

/// Uses generated client defaults for both dependency contexts.
#[derive(DependencyKey)]
#[dependency(value = Client, live = Client::test_value(), test = Client::test_value())]
pub struct Key;

/// Replaces the unimplemented callback with an empty callback.
pub fn configured() -> Client {
    Client {
        call: Arc::new(|| ()),
        ..Key::test_value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standalone_macros_do_not_enable_derives_on_core_or_facade() {
        // Each pair imports one trait and one derive. If either runtime package
        // leaks the standalone derive, Rust reports a duplicate macro import.
        use app::DependencyKey as AppKey;
        use renamed_core::DependencyKey as CoreKey;
        use renamed_macros::DependencyKey as CoreKey;
        use renamed_macros::DependencyKey as AppKey;

        #[derive(AppKey)]
        #[dependency(value = u8, live = 5)]
        struct First;

        #[derive(CoreKey)]
        #[dependency(value = u8, live = 7)]
        struct Second;

        assert_eq!(<First as CoreKey>::live_value(), 5);
        assert_eq!(<Second as AppKey>::live_value(), 7);
        assert_eq!(<Second as services::DependencyKey>::live_value(), 7);
    }

    #[test]
    fn configured_client_preserves_typed_failure_and_defaults() {
        let client = configured();
        assert_eq!(client.label, "renamed core");
        assert_eq!(
            (client.error)(String::from("sentinel")),
            Err(String::from("sentinel"))
        );
        (client.call)();
        assert_eq!(Key::live_value().label, "renamed core");
        assert_eq!(Key::test_value().label, "renamed core");
    }
}
