//@ error-in-other-file: 1 warning emitted
//@ normalize-stderr-test: "rca_test::TestActionTask" -> "TestActionTask"
// rustc qualifies this name only when the Local sibling is also available.
// The handle tracks work caused by the action. Dropping it does not cancel that work.
// Unwrap the Result so this checks TestActionTask's warning, not Result's.
pub async fn ignored(store: &mut rca_test::TestStore<String, ()>) {
    store.send(()).await.unwrap();
    //~^ WARN: /unused `(rca_test::)?TestActionTask` that must be used/
}

fn main() {}
