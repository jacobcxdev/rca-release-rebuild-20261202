//! Connects local public handles and builders to the common actor and lifecycle.

use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;

use super::{Command, CommandIngress, Driver, Feature, Local};
use crate::runtime::local::Runtime;
use crate::store::command::TerminalReply;
use crate::store::lifecycle::Lifecycle;
use crate::{
    ActionReceipt, ActionTask, DependencyKey, DependencyValues, ShutdownError, StoreBuildError,
    StoreStopped, TrySendError,
};

/// Mailbox admission restricted by the local command payload types.
type Ingress<S, A> = CommandIngress<Command<S, A, Local>>;

/// Sends actions to one owner-thread feature actor.
///
/// Clones share the actor and each retain logical Store ownership. Dropping
/// the final owner closes authority; the host must still dispose of its tasks.
/// State and actions need neither cloning nor thread-safe sharing.
///
/// Reducers, read queries, and observation selectors run on the actor.
/// If one panics, the panic propagates on the actor task, not through the request's reply.
/// Unwinding closes the Store for all handles. Later requests cannot run.
pub struct Store<S, A> {
    /// Command endpoint; retained ingress alone does not preserve Store authority.
    ingress: Arc<Ingress<S, A>>,
    /// Shared readiness, terminal status and logical owner count.
    lifecycle: Arc<Lifecycle>,
}

impl<S, A> Store<S, A> {
    /// Creates an owner-local feature Store with default configuration.
    ///
    /// # Panics
    ///
    /// Propagates a panic from the caller-supplied runtime driver.
    pub fn new<F: Feature<State = S, Action = A> + 'static>(
        state: S,
        feature: F,
        runtime: Runtime,
    ) -> Self
    where
        S: 'static,
        A: 'static,
    {
        StoreBuilder::new(state, feature, runtime).build_with_capacity(
            crate::store::builder::DEFAULT_NONZERO_MAILBOX_CAPACITY,
            #[cfg(feature = "test-util")]
            None,
        )
    }

    /// Starts configuration for an owner-local feature Store.
    pub fn builder<F: Feature<State = S, Action = A> + 'static>(
        state: S,
        feature: F,
        runtime: Runtime,
    ) -> StoreBuilder<S, A, F>
    where
        S: 'static,
        A: 'static,
    {
        StoreBuilder::new(state, feature, runtime)
    }

    /// Waits for installation without retaining a Store owner.
    ///
    /// # Errors
    ///
    /// Returns an error if the actor closes or fails before this wait observes
    /// readiness, even if installation had already finished.
    pub fn ready(
        &self,
    ) -> impl Future<Output = Result<(), crate::TaskAccessError>> + 'static + use<S, A> {
        Lifecycle::ready_weak(Arc::downgrade(&self.lifecycle))
    }

    /// Returns a weak named-operation view for this Store's root scope.
    ///
    /// Creating the view sends nothing. Polling a request starts admission.
    /// The actor handles requests in queue order without selecting or cloning user state.
    pub fn operation<K>(&self, key: K) -> super::Operation
    where
        S: 'static,
        A: 'static,
        K: std::hash::Hash + Eq + Send + Sync + 'static,
    {
        super::Operation::root(
            Arc::downgrade(&self.ingress),
            Arc::downgrade(&self.lifecycle),
            key,
        )
    }

    /// Folds committed contributions at an ordered, non-mutating actor position.
    ///
    /// Construction is inert. The first poll tries to enqueue the read. A callback may
    /// first-poll another read, which runs after the current read finishes;
    /// synchronously blocking on it inside the actor is unsupported.
    /// Input admission gates do not remove contributions.
    ///
    /// # Errors
    ///
    /// Returns readiness, closure or authority failures with conservative progress.
    ///
    /// # Panics
    ///
    /// User callbacks may panic. The actor then fails and publishes a terminal error.
    pub fn fold<K: crate::FoldKey>(
        &self,
        fold: &super::Fold<S, K>,
    ) -> impl Future<Output = Result<K::Value, crate::TaskAccessError>> + 'static + use<S, A, K>
    where
        S: 'static,
        A: 'static,
    {
        crate::store::fold::local::read(
            fold.clone(),
            Arc::downgrade(&self.ingress),
            Arc::downgrade(&self.lifecycle),
        )
    }

    /// Checks root readiness without evaluating a fold or releasing the test frontier.
    #[cfg(feature = "test-util")]
    pub(crate) fn validate_fold_for_test(&self) -> Result<(), crate::TaskAccessError> {
        self.lifecycle.access()
    }

    /// Reads committed fold values through the held deterministic frontier.
    #[cfg(feature = "test-util")]
    pub(crate) fn fold_for_test<K: crate::FoldKey>(
        &self,
        fold: &super::Fold<S, K>,
        gate: crate::testing::TransactionGateCore<S, A, Local>,
    ) -> impl Future<Output = Result<K::Value, crate::TaskAccessError>> + 'static + use<S, A, K>
    where
        S: 'static,
        A: 'static,
    {
        crate::store::fold::local::read_for_test(
            fold.clone(),
            Arc::downgrade(&self.ingress),
            Arc::downgrade(&self.lifecycle),
            self.lifecycle.root_identity(),
            gate,
        )
    }

    /// Acquires fixed subtree authority through the held deterministic frontier.
    #[cfg(feature = "test-util")]
    pub(crate) fn acquire_fold_for_test<K: crate::FoldKey, CS: 'static, CA: 'static>(
        &self,
        fold: &super::Fold<S, K>,
        site: &super::MountSite<S, CS, CA, A>,
        gate: crate::testing::TransactionGateCore<S, A, Local>,
    ) -> impl Future<Output = Result<Option<super::FoldView<K>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, K, CS, CA>
    where
        S: 'static,
        A: 'static,
    {
        crate::store::fold::local::acquire_for_test(
            fold.clone(),
            site.fold_registration(),
            Arc::downgrade(&self.ingress),
            Arc::downgrade(&self.lifecycle),
            gate,
        )
    }

    /// Reads an acquired fold after checking that it belongs to this root.
    #[cfg(feature = "test-util")]
    pub(crate) fn fold_view_for_test<K: crate::FoldKey>(
        &self,
        view: &super::FoldView<K>,
    ) -> impl Future<Output = Result<K::Value, crate::TaskAccessError>> + 'static + use<S, A, K>
    {
        view.read_for_test(self.lifecycle.root_identity())
    }

    /// Captures an installed subtree without evaluating contributions or selectors.
    ///
    /// Returns `None` for an absent installation in this Store. The view
    /// retains fixed authority and cannot retarget a later incarnation.
    ///
    /// # Errors
    ///
    /// Rejects another root, pre-readiness access, retired declarations and closed actors.
    pub fn acquire_fold<K: crate::FoldKey, CS: 'static, CA: 'static>(
        &self,
        fold: &super::Fold<S, K>,
        site: &super::MountSite<S, CS, CA, A>,
    ) -> impl Future<Output = Result<Option<super::FoldView<K>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, K, CS, CA>
    where
        S: 'static,
        A: 'static,
    {
        crate::store::fold::local::acquire(
            fold.clone(),
            site.fold_registration(),
            Arc::downgrade(&self.ingress),
            Arc::downgrade(&self.lifecycle),
        )
    }

    /// Acquires the currently installed child without retaining this Store or site.
    ///
    /// # Errors
    ///
    /// Rejects foreign roots, pre-readiness access, closed actors and retired declarations.
    pub fn acquire<CS: 'static, CA: 'static>(
        &self,
        site: &super::MountSite<S, CS, CA, A>,
    ) -> impl Future<Output = Result<Option<super::TaskContext<CS, CA>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, CS, CA>
    where
        S: 'static,
        A: 'static,
    {
        let lifecycle = Arc::downgrade(&self.lifecycle);
        let acquisition = site.acquire(self.lifecycle.root_identity());
        async move {
            let root = lifecycle.upgrade().ok_or_else(|| {
                crate::TaskAccessError::new(
                    crate::TaskAccessReason::StoreClosed,
                    crate::TaskProgress::NotStarted,
                )
            })?;
            root.access()?;
            drop(root);
            acquisition.await
        }
    }

    /// Acquires an owner-local command port at its ordered actor position.
    ///
    /// # Errors
    ///
    /// Rejects foreign roots, inaccessible actors and retired declarations.
    pub fn command_port<C: 'static>(
        &self,
        site: &super::CommandSite<S, C>,
    ) -> impl Future<Output = Result<Option<super::CommandPort<C>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, C>
    where
        S: 'static,
    {
        let lifecycle = Arc::downgrade(&self.lifecycle);
        let acquisition = site.acquire(
            self.lifecycle.root_identity(),
            #[cfg(feature = "test-util")]
            None,
        );
        async move {
            let root = lifecycle.upgrade().ok_or_else(|| {
                crate::TaskAccessError::new(
                    crate::TaskAccessReason::StoreClosed,
                    crate::TaskProgress::NotStarted,
                )
            })?;
            root.access()?;
            drop(root);
            acquisition.await
        }
    }

    /// Rejects inaccessible roots and foreign command sites before test acquisition.
    #[cfg(feature = "test-util")]
    pub(crate) fn validate_command_acquisition_for_test<C>(
        &self,
        site: &super::CommandSite<S, C>,
    ) -> Result<(), crate::TaskAccessError> {
        self.lifecycle.access()?;
        site.validate(&self.lifecycle.root_identity())
    }

    /// Routes a command acquisition through the test frontier when one is held.
    #[cfg(feature = "test-util")]
    pub(crate) fn command_port_for_test<C: 'static>(
        &self,
        site: &super::CommandSite<S, C>,
        gate: crate::testing::TransactionGateCore<S, A, Local>,
    ) -> impl Future<Output = Result<Option<super::CommandPort<C>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, C>
    where
        S: 'static,
        A: 'static,
    {
        let query: crate::store::command_port::local::AcquireSubmit = Box::new(move |call| {
            Box::pin(async move {
                if let Some(boundary) = gate.boundary() {
                    gate.acquire(boundary, call).await;
                    None
                } else {
                    Some(call)
                }
            })
        });
        let lifecycle = Arc::downgrade(&self.lifecycle);
        let acquisition = site.acquire(self.lifecycle.root_identity(), Some(query));
        async move {
            let root = lifecycle.upgrade().ok_or_else(|| {
                crate::TaskAccessError::new(
                    crate::TaskAccessReason::StoreClosed,
                    crate::TaskProgress::NotStarted,
                )
            })?;
            root.access()?;
            drop(root);
            acquisition.await
        }
    }

    /// Acquires parent-only input control without retaining this Store or site.
    ///
    /// Closing input preserves the installation and its live read, update,
    /// output and fold authority. Replacement requires explicit reacquisition.
    ///
    /// # Errors
    ///
    /// Rejects foreign roots, pre-readiness access and closed actors.
    pub fn input_gate<CS: 'static, CA: 'static>(
        &self,
        site: &super::MountSite<S, CS, CA, A>,
    ) -> impl Future<Output = Result<Option<crate::InputGate>, crate::TaskAccessError>>
    + 'static
    + use<S, A, CS, CA>
    where
        S: 'static,
        A: 'static,
    {
        let acquisition = self.acquire(site);
        async move { Ok(acquisition.await?.map(|context| context.input_gate())) }
    }

    /// Rejects inaccessible roots and foreign mount sites before test acquisition.
    #[cfg(feature = "test-util")]
    pub(crate) fn validate_acquisition_for_test<CS, CA>(
        &self,
        site: &super::MountSite<S, CS, CA, A>,
    ) -> Result<(), crate::TaskAccessError> {
        self.lifecycle.access()?;
        site.validate(&self.lifecycle.root_identity())
    }

    /// Acquires a child through the test frontier without retaining a Store owner.
    #[cfg(feature = "test-util")]
    pub(crate) fn acquire_for_test<CS: 'static, CA: 'static>(
        &self,
        site: &super::MountSite<S, CS, CA, A>,
        gate: crate::testing::TransactionGateCore<S, A, Local>,
    ) -> impl Future<Output = Result<Option<super::TaskContext<CS, CA>>, crate::TaskAccessError>>
    + 'static
    + use<S, A, CS, CA>
    where
        S: 'static,
        A: 'static,
    {
        let lifecycle = Arc::downgrade(&self.lifecycle);
        let acquisition = site.acquire_for_test(self.lifecycle.root_identity(), gate);
        async move {
            let root = lifecycle.upgrade().ok_or_else(|| {
                crate::TaskAccessError::new(
                    crate::TaskAccessReason::StoreClosed,
                    crate::TaskProgress::NotStarted,
                )
            })?;
            root.access()?;
            drop(root);
            acquisition.await
        }
    }

    /// Sends an action and waits for its commit.
    ///
    /// Admission starts on first poll. Dropping the waiter after admission
    /// discards its reply without retracting the action or its causal work.
    ///
    /// # Errors
    ///
    /// Returns an error if the Store stops before acknowledging the action.
    /// An error does not roll back changes the reducer already made.
    pub async fn send(&self, action: A) -> Result<ActionTask, StoreStopped> {
        crate::store::send_action(&self.ingress, action, None).await
    }

    /// Attempts immediate admission, retaining the action on failure.
    ///
    /// # Errors
    ///
    /// Returns the action when ingress is full or stopped.
    pub fn try_send(&self, action: A) -> Result<ActionReceipt, TrySendError<A>> {
        crate::store::try_send_action(&self.ingress, action)
    }

    /// Runs an owner-local query at an ordered actor position.
    ///
    /// Construction admits nothing. Before admission, waiter cancellation drops
    /// the query. After admission, waiter cancellation only discards the reply.
    /// Captures and results remain on the owner thread.
    ///
    /// # Errors
    ///
    /// Returns an error if admission fails or the reply channel closes empty.
    /// If `query` panics on the actor, the Store closes and this read returns [`StoreStopped`].
    pub async fn read<F, T>(&self, query: F) -> Result<T, StoreStopped>
    where
        F: FnOnce(&S) -> T + 'static,
        T: 'static,
    {
        let (command, receive) = crate::store::read::new_local_read(query);
        crate::store::ordered_reply(&self.ingress, Command::Read(command), receive).await
    }

    /// Registers a clone-free owner-local projection at an ordered position.
    ///
    /// The selector runs synchronously on the owner thread. A blocking selector blocks that thread.
    /// If the selector panics, it closes the Store, not just this observation.
    /// The panic propagates on the actor task.
    ///
    /// # Errors
    ///
    /// Returns an error if Store authority ends before registration.
    pub async fn observe<F, V>(
        &self,
        selector: F,
    ) -> Result<crate::observation::local::Observation<V>, StoreStopped>
    where
        S: 'static,
        A: 'static,
        F: Fn(&S) -> V + 'static,
        V: 'static,
    {
        crate::store::register_observation(
            &self.ingress,
            move |signal| crate::store::observation::local::new_registration(selector, signal),
            |registration, signal| {
                crate::observation::local::Observation::new(
                    registration.id,
                    signal,
                    registration.initial,
                    registration.version,
                    crate::store::observation::new_local_take_operation(
                        Arc::downgrade(&self.ingress),
                        registration.id,
                    ),
                )
            },
        )
        .await
    }

    /// Registers a distinct owner-local projection at an ordered position.
    ///
    /// The first value from `next` is the selection at registration.
    /// The actor retains a copy of the last published value for comparison.
    /// The selector and results stay on the owner thread. A slow reader can miss intermediate changes.
    /// A selector panic closes the Store as in [`Self::observe`].
    ///
    /// # Errors
    ///
    /// Returns an error if Store authority ends before registration.
    pub async fn observe_distinct<F, V>(
        &self,
        selector: F,
    ) -> Result<crate::observation::local::Observation<V>, StoreStopped>
    where
        S: 'static,
        A: 'static,
        F: Fn(&S) -> V + 'static,
        V: Clone + PartialEq + 'static,
    {
        crate::store::register_observation(
            &self.ingress,
            move |signal| {
                crate::store::observation::local::new_distinct_registration(selector, signal)
            },
            |registration, signal| {
                crate::observation::local::Observation::new(
                    registration.id,
                    signal,
                    registration.initial,
                    registration.version,
                    crate::store::observation::new_local_take_operation(
                        Arc::downgrade(&self.ingress),
                        registration.id,
                    ),
                )
            },
        )
        .await
    }

    /// Observes ordered public IDs without moving them off the owner thread.
    ///
    /// Uses the same snapshot and delivery rules as
    /// [`Store::observe_ordered_ids`](crate::Store::observe_ordered_ids).
    /// IDs and the projection need neither `Send` nor `Sync`. Each snapshot
    /// owns its IDs. It does not retain child authority. To observe child
    /// values instead, use [`Self::observe_distinct`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreStopped`] when Store authority ends before registration.
    pub async fn observe_ordered_ids<Id, ChildState, F>(
        &self,
        project: F,
    ) -> Result<crate::observation::local::Observation<Arc<[Id]>>, StoreStopped>
    where
        S: 'static,
        A: 'static,
        Id: Clone + Eq + 'static,
        ChildState: 'static,
        F: Fn(&S) -> &crate::KeyedState<Id, ChildState> + 'static,
    {
        use crate::store::observation::{distinct_ordered_ids, local};

        crate::store::register_observation(
            &self.ingress,
            move |signal| {
                local::new_registration_with_policy(
                    crate::KeyedState::ordered_ids_selector(project),
                    signal,
                    local::PublishPolicy::distinct_by(distinct_ordered_ids),
                )
            },
            |registration, signal| {
                crate::observation::local::Observation::new(
                    registration.id,
                    signal,
                    registration.initial,
                    registration.version,
                    crate::store::observation::new_local_take_operation(
                        Arc::downgrade(&self.ingress),
                        registration.id,
                    ),
                )
            },
        )
        .await
    }

    /// Waits until the current or a subsequent predicate selection is false.
    ///
    /// Registration starts on first poll. Values coalesce; ordinary drop
    /// releases observation without cancelling previously admitted work.
    pub fn wait_while<F>(&self, predicate: F) -> crate::observation::local::PredicateWait
    where
        S: 'static,
        A: 'static,
        F: Fn(&S) -> bool + 'static,
    {
        let store = self.clone();
        let terminal = crate::store::root_wait_terminal(&self.lifecycle);
        crate::observation::local::PredicateWait::new(
            async move {
                let observation = store.observe(predicate).await;
                drop(store);
                match observation {
                    Ok(observation) => {
                        crate::observation::local::wait_for_false(observation, terminal).await
                    }
                    Err(_) => crate::PredicateWaitOutcome::StoreStopped,
                }
            },
            None,
        )
    }

    /// Commits an action, then waits for a false predicate selection.
    ///
    /// The predicate first runs at registration. Other actions can commit
    /// between the send and registration. As with [`Self::wait_while`], the
    /// wait can miss a temporary false value.
    /// Explicit cancellation controls only this action's causal work;
    /// ordinary drop never retracts an admitted action.
    pub fn send_and_wait_while<F>(
        &self,
        action: A,
        predicate: F,
    ) -> crate::observation::local::PredicateWait
    where
        S: 'static,
        A: 'static,
        F: Fn(&S) -> bool + 'static,
    {
        let store = self.clone();
        let terminal = crate::store::root_wait_terminal(&self.lifecycle);
        let cancellation = Arc::new(crate::observation::wait::WaitCancellation::default());
        let sending = Arc::clone(&cancellation);
        crate::observation::local::PredicateWait::new(
            async move {
                if crate::store::send_action(&store.ingress, action, Some(sending))
                    .await
                    .is_err()
                {
                    return crate::PredicateWaitOutcome::StoreStopped;
                }
                let observation = store.observe(predicate).await;
                drop(store);
                match observation {
                    Ok(observation) => {
                        crate::observation::local::wait_for_false(observation, terminal).await
                    }
                    Err(_) => crate::PredicateWaitOutcome::StoreStopped,
                }
            },
            Some(cancellation),
        )
    }

    /// Performs ordered graceful shutdown after actor cleanup.
    ///
    /// Invalidates effect authority and issues aborts before returning. It
    /// does not wait for every runtime task wrapper to be polled to completion;
    /// the host must continue polling its runtime to dispose of those wrappers.
    ///
    /// # Errors
    ///
    /// Returns an error if authority already ended abortively.
    pub async fn shutdown(&self) -> Result<(), ShutdownError> {
        crate::store::shutdown(&self.ingress, &self.lifecycle).await
    }

    /// Returns the original owned state after ordered actor cleanup.
    ///
    /// Construction admits nothing. The first terminal command wins;
    /// abandoning an admitted reply does not retract shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error on competing terminal commands or abortive closure.
    #[expect(
        clippy::manual_async_fn,
        reason = "The owned terminal future explicitly exposes its static lifetime"
    )]
    pub fn shutdown_into_state(self) -> impl Future<Output = Result<S, StoreStopped>> + 'static
    where
        S: 'static,
        A: 'static,
    {
        async move {
            let (reply, receive) = futures_channel::oneshot::channel();
            let command =
                Command::<S, A, Local>::Shutdown(TerminalReply::State(Box::new(move |state| {
                    let _ = reply.send(state);
                })));
            let result = crate::store::ordered_reply(&self.ingress, command, receive).await;
            drop(self);
            result
        }
    }

    /// Returns whether Store authority has ended.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.lifecycle.is_closed()
    }

    /// Waits for closure without retaining a Store owner.
    pub fn closed(&self) -> impl Future<Output = ()> + 'static + use<S, A> {
        Lifecycle::wait_weak(Arc::downgrade(&self.lifecycle))
    }

    /// Returns ordered diagnostics for deterministic testing.
    ///
    /// # Errors
    ///
    /// If the actor cannot accept the request or return its reply, this method returns [`StoreStopped`].
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub async fn runtime_diagnostics(
        &self,
    ) -> Result<crate::testing::ActorDiagnostics, StoreStopped> {
        let (reply, receive) = async_channel::bounded(1);
        crate::store::ordered_reply(&self.ingress, Command::Snapshot(reply), receive.recv()).await
    }

    /// Returns ordered runtime counters for deterministic testing.
    ///
    /// # Errors
    ///
    /// If the actor cannot accept the request or return its reply, this method returns [`StoreStopped`].
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub async fn runtime_snapshot(&self) -> Result<crate::testing::RuntimeSnapshot, StoreStopped> {
        self.runtime_diagnostics()
            .await
            .map(crate::testing::ActorDiagnostics::into_runtime)
    }

    /// Ends authority during deterministic test teardown.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn abort_for_testing(&self) {
        self.lifecycle.abort(&self.ingress);
    }
}

impl<S, A> Clone for Store<S, A> {
    fn clone(&self) -> Self {
        self.lifecycle.add_owner();
        Self {
            ingress: Arc::clone(&self.ingress),
            lifecycle: Arc::clone(&self.lifecycle),
        }
    }
}

impl<S, A> Drop for Store<S, A> {
    fn drop(&mut self) {
        if self.lifecycle.drop_owner() {
            self.lifecycle.abort(&self.ingress);
        }
    }
}

impl<S, A> fmt::Debug for Store<S, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

/// Configures an owner-local Store using the common validated construction path.
pub struct StoreBuilder<S, A, F> {
    /// Initial state transferred only after configuration validation succeeds.
    state: S,
    /// Owned feature, wrapped only after validation.
    feature: F,
    /// Owner-thread host that receives and disposes of the actor future.
    runtime: Runtime,
    /// Portable dependency environment owned by this Store.
    dependencies: DependencyValues,
    /// Reporting endpoint, including an installed deterministic recorder.
    issues: crate::IssueReporter,
    /// User callback combined with the reporting endpoint during construction.
    issue_handler: Option<crate::issue::IssueHandler>,
    /// Optional owner-local observer installed before the first actor poll.
    #[cfg(feature = "diagnostics")]
    lifecycle_sink: Option<Box<<Local as super::Carriers<S, A>>::LifecycleSink>>,
    /// Requested waiting-command capacity, validated by configurable construction.
    mailbox_capacity: usize,
    /// Owned declarations bound before spawning, in declaration order.
    mounts: Vec<Box<<Local as super::Carriers<S, A>>::Mount>>,
    /// Records the action type without owning an action instance.
    action: PhantomData<fn(A)>,
    /// Deterministic frontier claimed only after capacity validation succeeds.
    #[cfg(feature = "test-util")]
    transaction_gate: Option<crate::testing::local::TransactionGate<S, A>>,
    /// Shared on demand by root-output and removable-child declarations.
    removal_root: Option<Rc<crate::store::removal::local::root::RootRegistration<S, A>>>,
}

impl<S: 'static, A: 'static, F> StoreBuilder<S, A, F> {
    /// Retains construction inputs without wrapping behaviour or spawning work.
    fn new(state: S, feature: F, runtime: Runtime) -> Self {
        Self {
            state,
            feature,
            runtime,
            dependencies: DependencyValues::new(),
            issues: crate::IssueReporter::default(),
            issue_handler: None,
            #[cfg(feature = "diagnostics")]
            lifecycle_sink: None,
            mailbox_capacity: crate::store::DEFAULT_MAILBOX_CAPACITY,
            mounts: Vec::new(),
            action: PhantomData,
            #[cfg(feature = "test-util")]
            transaction_gate: None,
            removal_root: None,
        }
    }

    /// Sets bounded command capacity.
    ///
    /// Defaults to [`crate::DEFAULT_MAILBOX_CAPACITY`]. Construction rejects
    /// zero before claiming a test gate or spawning an actor.
    #[must_use]
    pub const fn mailbox_capacity(mut self, capacity: usize) -> Self {
        self.mailbox_capacity = capacity;
        self
    }

    /// Observes lifecycle facts synchronously on this Store's owner thread.
    ///
    /// Replaces and drops the previous callback without invocation. Delivery
    /// runs in debug and release builds; blocking blocks the actor and
    /// panics propagate. Captures need neither `Send` nor `Sync`. See
    /// [`LifecycleEvent`](crate::diagnostics::LifecycleEvent) for ordering.
    #[cfg(feature = "diagnostics")]
    #[must_use]
    pub fn with_lifecycle_diagnostics(
        mut self,
        sink: impl FnMut(&crate::diagnostics::LifecycleEvent) + 'static,
    ) -> Self {
        self.lifecycle_sink = Some(Box::new(sink));
        self
    }

    /// Overrides one Store-owned dependency using the portable key contract.
    #[must_use]
    pub fn with_dependency<K: DependencyKey>(mut self, value: K::Value) -> Self {
        self.dependencies.set::<K>(value);
        self
    }

    /// Replaces the owned dependency environment.
    ///
    /// Earlier overrides are replaced; later overrides apply to this environment.
    #[must_use]
    pub fn with_dependency_values(mut self, values: DependencyValues) -> Self {
        self.dependencies = values;
        self
    }

    /// Installs a synchronous portable issue handler, invoked outside locks.
    ///
    /// Replaces the previous handler without invoking it. An installed test
    /// recorder still records each issue before the handler runs.
    #[must_use]
    pub fn with_issue_handler(
        mut self,
        handler: impl Fn(&crate::Issue) + Send + Sync + 'static,
    ) -> Self {
        self.issue_handler = Some(Box::new(handler));
        self
    }

    /// Installs the mandatory deterministic TestStore issue recorder.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn issue_recorder(mut self, recorder: crate::testing::IssueRecorder) -> Self {
        self.issues = recorder.into_reporter();
        self
    }

    /// Sets one highest-priority dependency for deterministic tests.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_test_dependency<K: DependencyKey>(mut self, value: K::Value) -> Self {
        self.dependencies.set_test::<K>(value);
        self
    }

    /// Selects test defaults without changing explicit dependency precedence.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_test_dependency_defaults(mut self) -> Self {
        self.dependencies.use_test_defaults();
        self
    }

    /// Prepares one production declaration for deferred test attachment.
    ///
    /// The closure owns the declaration; its site is weak. Applying the closure
    /// transfers the same declaration without constructing a child.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[expect(
        clippy::type_complexity,
        reason = "The opaque attachment closure and typed weak site are returned together without an allocation"
    )]
    pub fn defer_mount<Child, K>(
        descriptor: super::OptionalMount<S, Child, K>,
    ) -> (
        impl FnOnce(Self) -> Self + 'static,
        super::MountSite<S, Child::State, Child::Action, A>,
    )
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        let (owner, site) = crate::store::mount::local::attach_local(descriptor);
        (
            move |mut builder: Self| {
                builder.mounts.push(owner);
                builder
            },
            site,
        )
    }

    /// Prepares an incarnation-owned child recipe for deferred test attachment.
    ///
    /// The returned closure owns the declaration and recipe. Its site is weak.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[expect(
        clippy::type_complexity,
        reason = "The opaque attachment closure and typed weak site are returned together without an allocation"
    )]
    pub fn defer_mount_with_children<Child, K>(
        descriptor: super::OptionalMount<S, Child, K>,
        recipe: impl FnMut(
            &Child::State,
            &mut super::MountChildren<'_, S, A, Child::State, Child::Action>,
        ) + 'static,
    ) -> (
        impl FnOnce(Self) -> Self + 'static,
        super::MountSite<S, Child::State, Child::Action, A>,
    )
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        let (owner, site) = crate::store::mount::local::children::attach(descriptor, recipe);
        (
            move |mut builder: Self| {
                builder.mounts.push(owner);
                builder
            },
            site,
        )
    }

    /// Prepares the same production output owner for deferred test attachment.
    ///
    /// Calls `configure` immediately. The returned closure owns the registered
    /// handlers until attachment; the output handle is weak.
    ///
    /// # Panics
    ///
    /// Propagates a panic from `configure`.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    pub fn defer_output<O: 'static>(
        source: &super::MountSite<S, impl Sized + 'static, impl Sized + 'static, A>,
        configure: impl FnOnce(&mut super::OutputHandlers<S, A, O>),
    ) -> (impl FnOnce(Self) -> Self + 'static, super::Output<O>) {
        let (owner, output) =
            crate::store::output::local::attach(source.output_registration(), configure);
        (
            move |mut builder: Self| {
                builder.mounts.push(owner);
                builder
            },
            output,
        )
    }

    /// Installs the local typed deterministic transaction frontier.
    ///
    /// Replaces the previous gate handle without claiming an attachment.
    /// Construction claims the selected gate after capacity validation.
    #[cfg(feature = "test-util")]
    #[doc(hidden)]
    #[must_use]
    pub fn transaction_gate(mut self, gate: crate::testing::local::TransactionGate<S, A>) -> Self {
        self.transaction_gate = Some(gate);
        self
    }

    /// Validates configuration and spawns one owner-local actor.
    ///
    /// # Errors
    ///
    /// Rejects zero capacity and a gate attached or reserved by unfinished work.
    /// Failed construction drops its owned state, behaviour and callbacks.
    ///
    /// # Panics
    ///
    /// Propagates runtime-driver panics and panics from retired gate captures.
    pub fn build(self) -> Result<Store<S, A>, StoreBuildError>
    where
        F: Feature<State = S, Action = A> + 'static,
    {
        let capacity =
            NonZeroUsize::new(self.mailbox_capacity).ok_or_else(StoreBuildError::zero_capacity)?;

        #[cfg(feature = "test-util")]
        let gate = self
            .transaction_gate
            .as_ref()
            .map(crate::testing::local::TransactionGate::attach)
            .transpose()?;
        Ok(self.build_with_capacity(
            capacity,
            #[cfg(feature = "test-util")]
            gate,
        ))
    }

    /// Transfers validated inputs to the common actor and owner-thread runtime.
    fn build_with_capacity(
        self,
        capacity: NonZeroUsize,
        #[cfg(feature = "test-util")] gate: Option<
            crate::testing::TransactionGateBinding<S, A, Local>,
        >,
    ) -> Store<S, A>
    where
        F: Feature<State = S, Action = A> + 'static,
    {
        let (actor, ingress, lifecycle) = crate::store::builder::prepare_actor::<S, A, Local>(
            self.state,
            Box::new(Driver(self.feature)),
            self.runtime.clone(),
            self.dependencies,
            self.issues,
            self.issue_handler,
            capacity,
            self.mounts,
            #[cfg(feature = "diagnostics")]
            self.lifecycle_sink,
            #[cfg(feature = "test-util")]
            None,
            #[cfg(feature = "test-util")]
            gate,
        );
        self.runtime.spawn(Box::pin(actor.run()));
        Store { ingress, lifecycle }
    }
}

impl<S, A, F> fmt::Debug for StoreBuilder<S, A, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreBuilder")
            .field("runtime", &self.runtime)
            .field("mailbox_capacity", &self.mailbox_capacity)
            .finish_non_exhaustive()
    }
}

impl<S: 'static, A: 'static, F: Feature<State = S, Action = A> + 'static> StoreBuilder<S, A, F> {
    /// Creates one root owner on demand and reuses its registration thereafter.
    fn removal_root(&mut self) -> Rc<crate::store::removal::local::root::RootRegistration<S, A>> {
        Rc::clone(self.removal_root.get_or_insert_with(|| {
            let registration = crate::store::removal::local::root::RootRegistration::new();
            self.mounts
                .push(Box::new(crate::store::removal::local::root::RootOwner(
                    Rc::clone(&registration),
                )));
            registration
        }))
    }

    /// Declares root output using the ordinary strict-ancestor routing law.
    ///
    /// The root has no ancestor. Its output returns unhandled, even with a root handler.
    /// Calls `configure` immediately and retains the handlers in the builder.
    ///
    /// # Panics
    ///
    /// Propagates a panic from `configure`.
    pub fn root_output<O: 'static>(
        mut self,
        configure: impl FnOnce(&mut super::OutputHandlers<S, A, O>),
    ) -> (Self, super::Output<O>) {
        let source: Rc<dyn crate::store::output::local::OutputRegistration> = self.removal_root();
        let (owner, output) =
            crate::store::output::local::attach(Rc::downgrade(&source), configure);
        self.mounts.push(owner);
        (self, output)
    }

    /// Declares an optional child and checked ownership extraction from this root.
    ///
    /// `read` and `write` must select the same owning field and agree with
    /// `identity`. Selectors borrow State without mutating it; in particular,
    /// they must not replace the child during selection. They may have external
    /// side effects or panic. Removal mutates the field only after selection.
    #[expect(
        clippy::type_complexity,
        reason = "Construction returns the builder plus distinct acquisition and owning-removal capabilities"
    )]
    pub fn mount_removable<Child, K>(
        mut self,
        read: for<'s> fn(&'s S) -> &'s Option<Child::State>,
        write: for<'s> fn(&'s mut S) -> &'s mut Option<Child::State>,
        identity: impl FnMut(&S) -> Option<crate::MountIdentity<K>> + 'static,
        make: impl FnMut(&Child::State) -> Child + 'static,
    ) -> (
        Self,
        super::MountSite<S, Child::State, Child::Action, A>,
        super::RemovalSite<S, Child::State, A>,
    )
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        let root = self.removal_root();
        let (owner, site) =
            crate::store::mount::local::attach_owned_optional(read, write, identity, make);
        let removal =
            crate::store::removal::local::root_optional(&root, site.output_registration(), write);
        self.mounts.push(owner);
        (self, site, removal)
    }

    /// Declares owner-local handlers for one explicitly attached source.
    ///
    /// Calls `configure` immediately. The builder owns the registered handler
    /// captures; the returned output handle is weak and does not own them.
    ///
    /// # Panics
    ///
    /// Propagates a panic from `configure`.
    pub fn output<O: 'static>(
        self,
        source: &super::MountSite<S, impl Sized + 'static, impl Sized + 'static, A>,
        configure: impl FnOnce(&mut super::OutputHandlers<S, A, O>),
    ) -> (Self, super::Output<O>) {
        let (owner, output) =
            crate::store::output::local::attach(source.output_registration(), configure);
        (self.with_mount(owner), output)
    }

    /// Retains one declaration without reconciling or constructing its feature.
    pub(in crate::store) fn with_mount(
        mut self,
        owner: Box<<Local as super::Carriers<S, A>>::Mount>,
    ) -> Self {
        self.mounts.push(owner);
        self
    }

    /// Attaches an optional owner-local child to the common structural transaction.
    #[must_use]
    pub fn mount<Child, K>(self, descriptor: super::OptionalMount<S, Child, K>) -> Self
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        self.mount_with_site(descriptor).0
    }

    /// Attaches a child and returns its weak site for explicit fresh acquisition.
    pub fn mount_with_site<Child, K>(
        mut self,
        descriptor: super::OptionalMount<S, Child, K>,
    ) -> (Self, super::MountSite<S, Child::State, Child::Action, A>)
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        let (owner, site) = crate::store::mount::local::attach_local(descriptor);
        self.mounts.push(owner);
        (self, site)
    }

    /// Attaches an optional child with an incarnation-bound child recipe.
    pub fn mount_with_children<Child, K>(
        mut self,
        descriptor: super::OptionalMount<S, Child, K>,
        recipe: impl FnMut(
            &Child::State,
            &mut crate::store::mount::local::children::MountChildren<
                '_,
                S,
                A,
                Child::State,
                Child::Action,
            >,
        ) + 'static,
    ) -> (Self, super::MountSite<S, Child::State, Child::Action, A>)
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + Send + Sync + 'static,
    {
        let (owner, site) = crate::store::mount::local::children::attach(descriptor, recipe);
        self.mounts.push(owner);
        (self, site)
    }

    /// Attaches every keyed entry using fresh owner-local construction.
    ///
    /// Reorder/configuration retain Features and caches; a new entry stamp
    /// or explicit scope leave rebuilds them. Configuration changes expire
    /// captured authority. Selectors use this builder's actual root State.
    #[must_use]
    pub fn keyed<Child, K, ChildState>(
        mut self,
        read: for<'s> fn(&'s S) -> &'s crate::KeyedState<K, ChildState>,
        write: for<'s> fn(&'s mut S) -> &'s mut crate::KeyedState<K, ChildState>,
        mut make: impl FnMut(&K, &ChildState) -> crate::store::mount::local::EntryMount<Child> + 'static,
    ) -> Self
    where
        Child: Feature<State = ChildState> + 'static,
        ChildState: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + 'static,
    {
        let owner = crate::store::mount::local::children::keyed(
            crate::store::mounted::OptionalPath::new(|state| Some(state), |state| Some(state)),
            read,
            write,
            0,
            move |key, state, _| {
                (
                    make(key, state),
                    None::<
                        fn(
                            &ChildState,
                            &mut crate::store::mount::local::children::MountChildren<
                                '_,
                                S,
                                A,
                                ChildState,
                                Child::Action,
                            >,
                        ),
                    >,
                )
            },
        );
        self.mounts.push(Box::new(owner));
        self
    }

    /// Attaches a keyed collection with fresh child recipes for each incarnation.
    ///
    /// Departing subtrees of this collection drain before new entries are
    /// made in keyed order, followed by depth-first roster traversal. Nested
    /// retained collections reconcile there, not in a global retirement
    /// pass. Reorder/configuration preserve Features and recipes; replacement
    /// or explicit scope leave renews both. Returned callbacks own captures.
    #[must_use]
    pub fn keyed_with_children<Child, K, G, ChildState>(
        mut self,
        read: for<'s> fn(&'s S) -> &'s crate::KeyedState<K, ChildState>,
        write: for<'s> fn(&'s mut S) -> &'s mut crate::KeyedState<K, ChildState>,
        mut make: impl FnMut(&K, &ChildState) -> (crate::store::mount::local::EntryMount<Child>, G)
        + 'static,
    ) -> Self
    where
        Child: Feature<State = ChildState> + 'static,
        ChildState: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + 'static,
        G: FnMut(
                &ChildState,
                &mut crate::store::mount::local::children::MountChildren<
                    '_,
                    S,
                    A,
                    ChildState,
                    Child::Action,
                >,
            ) + 'static,
    {
        let owner = crate::store::mount::local::children::keyed(
            crate::store::mounted::OptionalPath::new(|state| Some(state), |state| Some(state)),
            read,
            write,
            0,
            move |key, state, _| {
                let (entry, recipe) = make(key, state);
                (entry, Some(recipe))
            },
        );
        self.mounts.push(Box::new(owner));
        self
    }

    /// Declares keyed root children with checked owning removal in each recipe.
    #[must_use]
    pub fn keyed_removable<Child, K, G>(
        mut self,
        read: for<'s> fn(&'s S) -> &'s crate::KeyedState<K, Child::State>,
        write: for<'s> fn(&'s mut S) -> &'s mut crate::KeyedState<K, Child::State>,
        make: impl FnMut(&K, &Child::State) -> (crate::local::EntryMount<Child>, G) + 'static,
    ) -> Self
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        K: Eq + std::hash::Hash + Clone + 'static,
        G: FnMut(
                &Child::State,
                &mut crate::store::mount::local::children::MountChildren<
                    '_,
                    S,
                    A,
                    Child::State,
                    Child::Action,
                >,
                crate::local::RemovalSite<S, Child::State, A>,
            ) + 'static,
    {
        let root: Rc<dyn crate::store::output::local::HandlerRegistration<S, S, A, A>> =
            self.removal_root();
        let owner = crate::store::mount::local::children::keyed_removable(
            crate::store::mounted::OptionalPath::new(|state| Some(state), |state| Some(state)),
            Rc::downgrade(&root),
            read,
            write,
            0,
            make,
        );
        self.mounts.push(Box::new(owner));
        self
    }

    /// Declares native stack children with checked pop-last removal in each recipe.
    #[must_use]
    pub fn stack_removable<Child, G>(
        mut self,
        read: for<'s> fn(&'s S) -> &'s crate::StackState<Child::State>,
        write: for<'s> fn(&'s mut S) -> &'s mut crate::StackState<Child::State>,
        make: impl FnMut(&crate::StackId, &Child::State) -> (crate::local::EntryMount<Child>, G)
        + 'static,
    ) -> Self
    where
        Child: Feature + 'static,
        Child::State: 'static,
        Child::Action: 'static,
        G: FnMut(
                &Child::State,
                &mut crate::store::mount::local::children::MountChildren<
                    '_,
                    S,
                    A,
                    Child::State,
                    Child::Action,
                >,
                crate::local::RemovalSite<S, Child::State, A>,
            ) + 'static,
    {
        let root: Rc<dyn crate::store::output::local::HandlerRegistration<S, S, A, A>> =
            self.removal_root();
        let owner = crate::store::mount::local::children::stack_removable(
            crate::store::mounted::OptionalPath::new(|state| Some(state), |state| Some(state)),
            Rc::downgrade(&root),
            read,
            write,
            0,
            make,
        );
        self.mounts.push(Box::new(owner));
        self
    }
}
