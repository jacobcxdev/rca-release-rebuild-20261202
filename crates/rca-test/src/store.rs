//! Drives production Store through deterministic exhaustive assertions.

use rca_core as core_api;
use std::fmt;
use std::panic::Location;
#[cfg(test)]
use std::sync::Arc;
use std::sync::Arc as CaptureOwner;
use std::sync::Mutex;
use std::time::Duration;

#[cfg(test)]
use rca_core::Reducer;
use rca_core::testing::{IssueRecorder, RuntimeSnapshot, TransactionGate};
use rca_core::{
    Clock, DependencyKey, DependencyValues, Issue, MonotonicInstant, Store, StoreBuilder,
};

use crate::{
    DEFAULT_STEP_BUDGET, DeterministicRuntime, DriveReport, FinishDiagnostics, TestActionTask,
    TestStoreError,
};

mod api;
mod assertions;
mod focused;
#[doc(inline)]
pub use focused::OmissionReporting;
#[cfg(feature = "local")]
pub(crate) mod local;
mod obligations;
use assertions::{Assertions, Coverage};
use obligations::DeclaredCaptures;
#[cfg(feature = "local")]
pub(crate) use obligations::local as local_captures;
#[doc(inline)]
pub use obligations::{CaptureExpectations, CaptureKey};

/// Stages the portable declaration values for one focused transaction.
type ExpectedCaptures<State> = Vec<obligations::ExpectedCapture<State>>;

/// Controls whether the test can skip a pending mutation without running it.
///
/// In either mode, a focused receive can run a mutation without checking its state changes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Exhaustivity {
    /// Rejects `skip_received`.
    #[default]
    Exhaustive,
    /// Permits `skip_received` for non-structural mutations.
    NonExhaustive,
}

api::test_store_api!(
    core_api,
    [Send],
    [Sync],
    r#"
Enable the `test-util` feature on `rca`.

```
# mod rca { pub use rca_core::{Clock, DependencyKey, Effect, ReduceContext, Reducer}; pub use rca_test::TestStore; }
use rca::{Clock, DependencyKey, Effect, ReduceContext, Reducer, TestStore};
struct Client { clock: Clock }
struct ClientKey;
impl DependencyKey for ClientKey {
    type Value = Client;
    fn live_value() -> Client { panic!("construct from the Store runtime") }
}
struct Feature;
impl Reducer for Feature {
    type State = ();
    type Action = ();
    fn reduce(&mut self, _: &mut (), _: &(), _: &mut ReduceContext<'_>) -> Effect<()> {
        Effect::none()
    }
}
let store = TestStore::builder((), Feature)
    .with_clock_dependency::<ClientKey>(|clock| Client { clock })
    .build();
```
"#,
    r#"
Enable the `test-util` feature on `rca`.

```
# mod rca { pub use rca_core::{Effect, ReduceContext, Reducer}; pub use rca_test::TestStore; }
# use rca::{Effect, ReduceContext, Reducer};
use rca::TestStore;
# struct Feature;
# impl Reducer for Feature {
# type State = (u32, String);
# type Action = ();
# fn reduce(&mut self, _: &mut Self::State, _: &(), _: &mut ReduceContext<'_>) -> Effect<()> { Effect::none() }
# }
let store = TestStore::builder((0, "private".to_owned()), Feature)
    .with_snapshot_renderer(|snapshot| format!("count: {}\nsecret: [redacted]", snapshot.0))
    .build();
# drop(store);
```
"#
);

impl<State, Action, R, Snapshot> TestStoreBuilder<State, Action, R, Snapshot>
where
    State: Send + 'static,
    Action: Send + 'static,
    R: Send + 'static,
{
    /// Attaches a root-declared child with ordinary and narrow command acquisition sites.
    ///
    /// Child construction waits until the test releases the structural transaction.
    /// To check a command before its mapper runs, use `receive_command`.
    /// A focused receive can also run the command without matching it.
    #[expect(
        clippy::type_complexity,
        reason = "Construction returns the builder and independently typed child and command sites"
    )]
    pub fn mount_with_command<Child, K, C>(
        mut self,
        descriptor: rca_core::OptionalMount<State, Child, K>,
        mapper: impl FnMut(C) -> Child::Action + Send + 'static,
    ) -> (
        Self,
        rca_core::MountSite<State, Child::State, Child::Action, Action>,
        rca_core::CommandSite<State, C>,
    )
    where
        Child: rca_core::Feature + Send + 'static,
        Child::State: Send + 'static,
        Child::Action: Send + 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
        C: Send + 'static,
    {
        let (attach, site, command_site) =
            StoreBuilder::<State, Action, R>::defer_mount_with_command(descriptor, mapper);
        self.dependencies
            .push(Box::new(move |builder, _| attach(builder)));
        (self, site, command_site)
    }
}

/// Checks actor-owned work; deterministic scheduler sleeps are checked separately.
fn has_unfinished_work(snapshot: &RuntimeSnapshot) -> bool {
    !snapshot.live_task_ids.is_empty()
        || snapshot.cancellation_count != 0
        || !snapshot.timer_deadlines.is_empty()
        || snapshot.observation_count != 0
}

#[cfg(test)]
mod completion_tests;
