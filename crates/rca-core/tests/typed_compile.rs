//! Checks typed task domains, retained values and transaction-gate compatibility.

#[test]
#[cfg_attr(miri, ignore = "compiler fixtures launch rustc")]
fn typed_tasks_keep_domain_and_retained_lifetime_boundaries() {
    let tests = trybuild::TestCases::new();
    tests.pass("tests/ui/typed_tasks/send_only_state_and_action.rs");
    tests.pass("tests/ui/typed_tasks/owned_read_and_capture.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/typed_tasks/mismatched_task_state.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/typed_tasks/mismatched_task_state_with_local.rs");
    tests.compile_fail("tests/ui/typed_tasks/async_update_callback.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/typed_tasks/borrowed_task_capture.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/typed_tasks/borrowed_task_capture_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/typed_tasks/non_send_task_capture.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/typed_tasks/non_send_task_capture_with_local.rs");
    #[cfg(not(feature = "local"))]
    tests.compile_fail("tests/ui/typed_tasks/non_send_update_result.rs");
    #[cfg(feature = "local")]
    tests.compile_fail("tests/ui/typed_tasks/non_send_update_result_with_local.rs");
}

#[test]
#[cfg(feature = "test-util")]
#[cfg_attr(miri, ignore = "compiler fixtures launch rustc")]
fn typed_gate_rejects_the_wrong_state() {
    trybuild::TestCases::new().compile_fail("tests/ui/typed_tasks/mismatched_gate_state.rs");
}
