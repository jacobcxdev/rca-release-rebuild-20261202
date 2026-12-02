//! Checks that extracted data can leave the removal callback but its turn authority cannot.
//! On the shared Store, deferred output and its receiver must satisfy the transfer and lifetime bounds.

#[test]
#[cfg_attr(miri, ignore = "compiler fixtures launch rustc")]
fn removed_child_keeps_turn_and_owned_output_boundaries() {
    let tests = trybuild::TestCases::new();
    tests.pass("tests/ui/child_removal/owned_payload.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/child_removal/handle_escape.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/child_removal/handle_escape_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/child_removal/output_error_escape.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/child_removal/output_error_escape_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/child_removal/handle_shortened_lifetime.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/child_removal/handle_shortened_lifetime_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/child_removal/non_send_receiver.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/child_removal/non_send_receiver_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/child_removal/borrowed_output.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/child_removal/borrowed_output_with_local.rs");
}
