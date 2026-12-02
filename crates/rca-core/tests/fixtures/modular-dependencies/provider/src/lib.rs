//! Supplies defaults without implementing foreign traits for foreign keys.

use modular_interface::{Client, ClientKey};
use rca_dependencies::{DependencyDefaults, DependencyRegistrationError, DependencyValues};

/// Registers explicit constructors in an environment owned by the caller.
///
/// # Errors
/// Returns the submitted bundle if this key already has a registration or a previous default attempt, even a failed one.
pub fn register(
    values: &mut DependencyValues,
) -> Result<(), DependencyRegistrationError<ClientKey>> {
    values.register_defaults(
        DependencyDefaults::<ClientKey>::new()
            .with_live(|| Client::new(|| "production"))
            .with_test(|| Client::new(|| "fixture"))
            .with_preview(|| Client::new(|| "preview")),
    )
}

#[test]
fn independently_owned_provider_can_register_foreign_interface_defaults() {
    use rca_dependencies::DependencyDefaultPolicy;
    for (policy, expected) in [
        (DependencyDefaultPolicy::Live, "production"),
        (DependencyDefaultPolicy::Test, "fixture"),
        (DependencyDefaultPolicy::Preview, "preview"),
    ] {
        let mut values = DependencyValues::for_policy(policy);
        register(&mut values).unwrap();
        assert_eq!(values.get_or_insert::<ClientKey>().call(), expected);
    }
}
