//! Owned projection and profile transfer boundaries for transaction reactions.

#[test]
#[cfg_attr(miri, ignore = "compiler fixtures launch rustc")]
fn changed_reactions_keep_only_owned_projection_and_profile_bounds() {
    let tests = trybuild::TestCases::new();
    tests.pass("tests/ui/reactions/shared_local_projection.rs");
    #[cfg(feature = "local")]
    tests.pass("tests/ui/reactions/local_rc_capture.rs");
    tests.compile_fail("tests/ui/reactions/borrowed_projection.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/reactions/shared_non_send_callback.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/reactions/shared_non_send_callback_with_local.rs");
    #[cfg(all(not(feature = "local"), not(feature = "diagnostics")))]
    tests.compile_fail("tests/ui/reactions/shared_non_send_task.rs");
    #[cfg(all(feature = "local", not(feature = "diagnostics")))]
    tests.compile_fail("tests/ui/reactions/shared_non_send_task_with_local.rs");
    #[cfg(all(not(feature = "local"), feature = "diagnostics"))]
    tests.compile_fail("tests/ui/reactions/shared_non_send_task_with_diagnostics.rs");
    #[cfg(all(feature = "local", feature = "diagnostics"))]
    tests.compile_fail("tests/ui/reactions/shared_non_send_task_with_local_and_diagnostics.rs");
}
