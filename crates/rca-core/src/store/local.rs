//! Owner-local authoring and Store frontends for the common actor engine.
//!
//! Local callbacks, actions, state and futures need not implement `Send` or `Sync`.
//! The caller's runtime polls and drops them on its owner thread. The common
//! kernel still owns admission, scope authority, cancellation and transaction order.
//! Dependency values, identity keys and synchronous issue handlers retain their
//! portable contracts. Local execution does not make blocking callbacks pre-emptible.

use std::pin::Pin;
use std::rc::Rc;
use std::sync::Weak;

use futures_util::future::AbortHandle;

use super::carriers::{Carriers, EffectLeaf, Execution};
use super::command::{Command, CommitReceiver, Provenance};
use super::ingress::CommandIngress;
use super::scope::{ScopeAuthority, ScopeToken};
use super::task_context::{ReadCall, ReadInput, UpdateCall};
use super::transaction::{EffectAdmission, admit_effect_action};
use crate::effect::leaves::{EffectLeaves, EffectValue};
use crate::effect::registry::{PreparedTask, TaskRegistry};
use crate::effect::{
    EffectSendFuture, OneShotDeadline, Program, RuntimeLeaf, UnscopedCancellationIdentity,
};
use crate::feature::{ReduceDriver, Work, WorkItem};
use crate::{EffectSendError, ReduceContext};

pub use super::command_port::local::{CommandPort, CommandReceipt, CommandSite, TryCommandError};
pub use super::fold::local::{Fold, FoldView};
pub use super::mount::local::children::MountChildren;
pub use super::mount::local::{
    EntryMount, LocalMountSite as MountSite, LocalOptionalMount as OptionalMount, RootMount,
};
pub use super::operation::local::Operation;
pub use super::output::local::{Output, OutputHandlers};

#[doc(inline)]
pub use super::removal::local::{RemovalSite, RemovedChild, RemovedOutputError};
pub(super) use super::task_context::local::LocalReply;
pub use super::task_context::local::{Task, TaskContext};

/// Owned runtime work that can retain owner-thread captures across suspension.
pub(super) type LocalFuture = Pin<Box<dyn Future<Output = ()>>>;

/// Suspends full-mailbox admission before returning the existing commit receiver.
pub(super) type AdmissionFuture =
    Pin<Box<dyn Future<Output = Result<CommitReceiver, EffectSendError>>>>;

/// Uses immediate admission outcomes without allocating a waiting future.
pub(super) type SendFuture = EffectSendFuture<AdmissionFuture>;

#[cfg(feature = "local")]
pub use frontend::{Store, StoreBuilder};

#[cfg(feature = "local")]
mod frontend;

/// Selects non-`Send` command, callback and runtime types for the common kernel.
pub(crate) struct Local;

/// Selects owner-local callable leaves within the common effect program.
pub(crate) struct LocalEffects;

/// Describes owner-local work interpreted by the Store actor.
pub struct Effect<A> {
    /// Owned declarations interpreted after the current reduction commits.
    pub(super) program: Program<A, LocalEffects>,
    /// Optional originating scope retained through composition and mapping.
    pub(super) scope: Option<ScopeToken>,
}

impl<A> Default for Effect<A> {
    fn default() -> Self {
        Self::none()
    }
}

/// Sends causal actions without retaining a Store owner.
pub struct EffectSender<A> {
    /// Shared local sender closure retaining causal authority, not Store ownership.
    send: Rc<dyn Fn(A) -> SendFuture>,
}

impl<A> std::fmt::Debug for Effect<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Effect").finish_non_exhaustive()
    }
}

impl<A> std::fmt::Debug for EffectSender<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EffectSender").finish_non_exhaustive()
    }
}

impl<A> Clone for EffectSender<A> {
    fn clone(&self) -> Self {
        Self {
            send: Rc::clone(&self.send),
        }
    }
}

impl<A> EffectSender<A> {
    /// Retains an admission operation that clones without duplicating its captures.
    pub(super) fn new(send: impl Fn(A) -> SendFuture + 'static) -> Self {
        Self {
            send: Rc::new(send),
        }
    }

    /// Sends a causal action and waits for its commit.
    ///
    /// The first poll tries to submit the action. Once submitted, dropping
    /// the wait does not retract it. A successful reply does not wait for
    /// effects started by that action.
    ///
    /// # Errors
    ///
    /// Returns an error if cancellation, input closure, or Store termination rejects delivery.
    pub async fn send(&self, action: A) -> Result<(), EffectSendError> {
        (self.send)(action).await
    }
}

impl<A> EffectLeaves<A> for LocalEffects {
    type Effect = Effect<A>;
    type Run = Box<dyn FnOnce(EffectSender<A>) -> LocalFuture>;
    type FallibleRun = Box<dyn FnOnce(EffectSender<A>, Provenance, AbortHandle) -> LocalFuture>;
    type Future = Pin<Box<dyn Future<Output = Option<A>>>>;
    type Interval = Box<dyn FnMut() -> A>;
}

impl<A> EffectValue<A, LocalEffects> for Effect<A> {
    fn from_parts(program: Program<A, LocalEffects>, scope: Option<ScopeToken>) -> Self {
        Self { program, scope }
    }

    fn into_parts(self) -> (Program<A, LocalEffects>, Option<ScopeToken>) {
        (self.program, self.scope)
    }

    fn parts_mut(&mut self) -> (&mut Program<A, LocalEffects>, &mut Option<ScopeToken>) {
        (&mut self.program, &mut self.scope)
    }

    fn is_none(&self) -> bool {
        matches!(self.program, Program::None)
    }
}

impl<A> Effect<A> {
    /// Associates this work with a named operation in its originating scope.
    ///
    /// As with nested [`Self::cancellable`] keys, registration uses more stack space for each level.
    #[must_use]
    pub fn named<K>(self, key: K, policy: crate::OperationPolicy) -> Self
    where
        K: std::hash::Hash + Eq + Send + Sync + 'static,
    {
        Self {
            program: Program::Named {
                effect: Box::new(self),
                declaration: crate::effect::operation::OperationDeclaration::new(key, policy),
            },
            scope: None,
        }
    }

    /// Produces no work.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            program: Program::None,
            scope: None,
        }
    }

    /// Combines effects without waiting for one to finish before starting the next.
    ///
    /// The Store registers non-empty effects in input order. The runtime decides
    /// when each task runs. For sequential work, use [`Self::concatenate`].
    ///
    /// Consumes the iterator synchronously without retaining its borrows.
    /// Returns no work without allocating when every effect is empty.
    pub fn merge(effects: impl IntoIterator<Item = Self>) -> Self {
        crate::effect::leaves::merge::<A, LocalEffects>(effects)
    }
}

impl<A: 'static> Effect<A> {
    /// Excludes cancellation identities inherited from the triggering action.
    ///
    /// Explicit cancellation wrappers remain effective regardless of modifier
    /// order. Root action-task cancellation, structural scope removal and Store
    /// shutdown still own this work. This does not detach a task or let an
    /// obsolete triggering action pass admission.
    ///
    /// Wrap an entire sequence to transfer its continuation. Wrapping one
    /// element does not protect its enclosing sequence or later elements.
    #[must_use]
    pub fn without_inherited_cancellation(self) -> Self {
        if matches!(self.program, Program::None) {
            return self;
        }
        Self {
            scope: self.scope,
            program: Program::WithoutInheritedCancellation(Box::new(self)),
        }
    }

    /// Sends one causal action.
    pub fn send(action: A) -> Self {
        Self {
            program: Program::Send(action),
            scope: None,
        }
    }

    /// Starts each effect after its predecessor finishes.
    pub fn concatenate(effects: impl IntoIterator<Item = Self>) -> Self {
        Self {
            program: Program::Concatenate(effects.into_iter().collect()),
            scope: None,
        }
    }

    /// Cancels every live generation matching `id` in this reducer scope.
    ///
    /// Keys must obey the identity stability law of [`Self::cancellable`],
    /// starting when they are passed to this constructor.
    pub fn cancel<ID>(id: ID) -> Self
    where
        ID: std::hash::Hash + Eq + Send + Sync + 'static,
    {
        Self {
            program: Program::Cancel(UnscopedCancellationIdentity::new(id)),
            scope: None,
        }
    }

    /// Associates this effect with one typed cancellation identity.
    ///
    /// Independently created equal keys of the same Rust type match within the
    /// current reducer scope. Other types and reducer scopes remain distinct.
    ///
    /// Keep `Eq` and `Hash` coherent and the key's identity stable from this call
    /// until the effect and its registered work release the key. Owning a key
    /// does not freeze shared interior state: its hash is cached at construction,
    /// but equality still observes the stored value. Changing identity during
    /// this interval is invalid input; cancellation behaviour is not guaranteed.
    ///
    /// Registration uses stack space proportional to the nesting depth of names and cancellation keys.
    /// Use a small, fixed number of groups. Do not nest one group per item in unbounded input.
    #[must_use]
    pub fn cancellable<ID>(self, id: ID) -> Self
    where
        ID: std::hash::Hash + Eq + Send + Sync + 'static,
    {
        Self {
            program: Program::Cancellable {
                effect: Box::new(self),
                identity: UnscopedCancellationIdentity::new(id),
                cancel_in_flight: false,
            },
            scope: None,
        }
    }

    /// Replaces live effects sharing one typed cancellation identity.
    ///
    /// Keys must obey the identity stability law of [`Self::cancellable`],
    /// starting when they are passed to this constructor.
    #[must_use]
    pub fn cancellable_in_flight<ID>(self, id: ID) -> Self
    where
        ID: std::hash::Hash + Eq + Send + Sync + 'static,
    {
        Self {
            program: Program::Cancellable {
                effect: Box::new(self),
                identity: UnscopedCancellationIdentity::new(id),
                cancel_in_flight: true,
            },
            scope: None,
        }
    }

    /// Sends one causal action when a relative timer becomes due.
    ///
    /// The Store adds `duration` to the runtime clock sample for the turn that
    /// registers the timer, not to the time the caller receives a commit reply.
    /// Delivery happens in a later actor turn and can be late.
    pub fn send_after(duration: std::time::Duration, action: A) -> Self {
        Self {
            program: Program::ScheduledSend {
                deadline: OneShotDeadline::After(duration),
                action,
            },
            scope: None,
        }
    }

    /// Sends one action no earlier than an absolute monotonic deadline.
    ///
    /// Use the Store runtime's clock origin, for example a deadline derived from
    /// [`crate::local::Runtime::now`]. Clock origins are not checked or translated.
    /// Delaying or sequencing this effect does not rebase its deadline. Even
    /// if it is already due, the actor handles it in a later timer batch, not
    /// during this reduction.
    /// [`crate::MonotonicInstant::MAX`] stays pending until cancelled or shut down.
    /// Mapping preserves the deadline. Task, scope and cancellation ownership
    /// remain the same as for [`Self::send_after`].
    pub fn send_at(deadline: crate::MonotonicInstant, action: A) -> Self {
        Self {
            program: Program::ScheduledSend {
                deadline: OneShotDeadline::At(deadline),
                action,
            },
            scope: None,
        }
    }

    /// Delays execution of this effect program.
    ///
    /// Waiting starts when the Store reaches this program. Construction and
    /// mapping remain eager; put external operations inside [`Self::run`].
    /// Zero duration returns this effect unchanged; an empty effect stays empty.
    /// Positive durations use saturating monotonic deadlines.
    ///
    /// Cancellation wrappers outside the delay own waiting and execution; inner
    /// wrappers register after waiting. For debounce, use
    /// `effect.delay(duration).cancellable_in_flight(id)`. Root task cancellation,
    /// structural removal and shutdown retain ownership of both phases. A
    /// surrounding sequence waits for the child program, not only its timer.
    /// Place an inherited-cancellation boundary outside the delay to transfer
    /// both phases; an inner boundary cannot rescue an already cancelled wait.
    #[must_use]
    pub fn delay(self, duration: std::time::Duration) -> Self {
        if duration.is_zero() || matches!(self.program, Program::None) {
            return self;
        }
        let scope = self.scope;
        let wait = Self {
            program: Program::Wait(duration),
            scope: None,
        };
        Self {
            program: Program::Concatenate([wait, self].into()),
            scope,
        }
    }

    /// Generates fixed-rate actions until cancelled.
    ///
    /// # Panics
    ///
    /// Panics when `period` is zero.
    pub fn interval<F>(period: std::time::Duration, make_action: F) -> Self
    where
        F: FnMut() -> A + 'static,
    {
        assert!(!period.is_zero(), "interval period must be non-zero");
        Self {
            program: Program::<A, LocalEffects>::Interval {
                period,
                make_action: Box::new(make_action),
            },
            scope: None,
        }
    }

    /// Starts owner-local asynchronous work after the transaction commits.
    ///
    /// The factory runs on the registered body's first poll, not at construction.
    /// Cancellation cannot interrupt a poll that blocks or spins indefinitely.
    /// Long-running work must await or yield so the owner thread can make progress.
    ///
    /// # Panics
    ///
    /// A panic from the factory or its future propagates on the runtime task.
    /// When the Store processes that failure, the actor fails. The original action has already committed.
    pub fn run<F, Fut>(run: F) -> Self
    where
        F: FnOnce(EffectSender<A>) -> Fut + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        Self {
            program: Program::Runtime(RuntimeLeaf::<A, LocalEffects>::Run(Box::new(
                move |sender| Box::pin(run(sender)),
            ))),
            scope: None,
        }
    }

    /// Maps emitted actions without changing work ordering.
    ///
    /// Immediate and delayed-send actions map synchronously. Direct eager and
    /// action-free variants need no callback storage, nor does a singleton merge
    /// of an immediate send. Other nested and deferred programs use shared
    /// callback storage. Deferred work retains the mapper until its last owner
    /// drops. Captures can be owner-local.
    pub fn map<B: 'static>(self, map: impl Fn(A) -> B + 'static) -> Effect<B> {
        crate::effect::map::map_with::<A, B, LocalEffects, LocalEffects, _, _>(self, map, |map| {
            Rc::new(map) as Rc<dyn Fn(A) -> B>
        })
    }

    /// Emits the optional result of an owner-local future.
    ///
    /// This constructor takes ownership without polling the future. To defer construction too, use [`Self::run`].
    ///
    /// # Panics
    ///
    /// If the future panics during a poll, the panic propagates on the runtime task.
    /// The Store handles the failed task as in [`Self::run`].
    pub fn future(future: impl Future<Output = Option<A>> + 'static) -> Self {
        Self {
            program: Program::Runtime(RuntimeLeaf::<A, LocalEffects>::Future(Box::pin(future))),
            scope: None,
        }
    }

    /// Runs fallible work and handles its error under the same causal authority.
    pub fn try_run<E, F, Fut, H, HFut>(run: F, handler: H) -> Self
    where
        F: FnOnce(EffectSender<A>) -> Fut + 'static,
        Fut: Future<Output = Result<(), crate::EffectError<E>>> + 'static,
        H: FnOnce(E, EffectSender<A>) -> HFut + 'static,
        HFut: Future<Output = ()> + 'static,
    {
        Self {
            program: Program::Runtime(RuntimeLeaf::<A, LocalEffects>::Fallible(Box::new(
                move |sender, provenance, cancellation| {
                    Box::pin(async move {
                        let next = crate::effect::fallible::handle_result(
                            run(sender.clone()).await,
                            sender,
                            &provenance,
                            &cancellation,
                            handler,
                        );
                        drop(provenance);
                        drop(cancellation);
                        if let Some(next) = next {
                            next.await;
                        }
                    })
                },
            ))),
            scope: None,
        }
    }

    /// Reports live failures while retaining their original typed causes.
    ///
    /// Uses the same live-at-result guard and reporting contract as
    /// [`crate::Effect::try_run_reported`], without requiring owner-local captures,
    /// futures or causes to implement `Send`. The explicit reporter remains
    /// portable. Success, explicit cancellation and invalidated authority invoke
    /// neither the issue factory nor the outcome callback.
    ///
    /// For a live failure, the lazy issue factory borrows the original cause.
    /// Its location is replaced with this constructor's caller location. The
    /// synchronous outcome callback receives the cause and independent delivery
    /// evidence even if the reporter is disabled or closed. No ambient reporter
    /// is consulted.
    ///
    /// # Examples
    ///
    /// Enable the `local` feature on `rca`.
    ///
    /// ```
    /// # use rca_core as rca;
    /// use std::rc::Rc;
    /// use rca::{EffectError, Issue, IssueReporter, local::Effect};
    /// let cause = Rc::new(7);
    /// let effect: Effect<()> = Effect::try_run_reported(
    ///     move |_| async move { Err(EffectError::Failed(cause)) },
    ///     IssueReporter::default(),
    ///     |_| Issue::new("load.failed", "loading failed"),
    ///     |report| assert_eq!(*report.result.unwrap_err(), 7),
    /// );
    /// ```
    ///
    /// # Panics
    ///
    /// Polling propagates operation, factory, reporter and outcome callback panics.
    /// A panicking reporter prevents the outcome callback from running.
    #[track_caller]
    pub fn try_run_reported<Error, Operation, OperationFuture, MakeIssue, Outcome>(
        operation: Operation,
        reporter: crate::IssueReporter,
        issue: MakeIssue,
        outcome: Outcome,
    ) -> Self
    where
        Operation: FnOnce(EffectSender<A>) -> OperationFuture + 'static,
        OperationFuture: Future<Output = Result<(), crate::EffectError<Error>>> + 'static,
        MakeIssue: FnOnce(&Error) -> crate::Issue + 'static,
        Outcome:
            FnOnce(crate::issue::OperationReport<(), Error, std::convert::Infallible>) + 'static,
    {
        let location = std::panic::Location::caller();
        Self {
            program: Program::Runtime(RuntimeLeaf::<A, LocalEffects>::Fallible(Box::new(
                move |sender, provenance, cancellation| {
                    Box::pin(async move {
                        crate::effect::fallible::report_result(
                            operation(sender).await,
                            &provenance,
                            &cancellation,
                            &reporter,
                            location,
                            issue,
                            outcome,
                        );
                    })
                },
            ))),
            scope: None,
        }
    }
}

impl<S: 'static, A: 'static> crate::effect::map::MapLeaves<S, A, LocalEffects, LocalEffects>
    for Rc<dyn Fn(S) -> A>
{
    fn action(&self, action: S) -> A {
        self(action)
    }

    fn run(
        self,
        run: <LocalEffects as EffectLeaves<S>>::Run,
    ) -> <LocalEffects as EffectLeaves<A>>::Run {
        Box::new(move |sender| run(EffectSender::new(move |source| (sender.send)(self(source)))))
    }

    fn fallible(
        self,
        run: <LocalEffects as EffectLeaves<S>>::FallibleRun,
    ) -> <LocalEffects as EffectLeaves<A>>::FallibleRun {
        Box::new(move |sender, provenance, cancellation| {
            run(
                EffectSender::new(move |source| (sender.send)(self(source))),
                provenance,
                cancellation,
            )
        })
    }

    fn future(
        self,
        future: <LocalEffects as EffectLeaves<S>>::Future,
    ) -> <LocalEffects as EffectLeaves<A>>::Future {
        Box::pin(async move { future.await.map(|action| self(action)) })
    }

    fn interval(
        self,
        mut interval: <LocalEffects as EffectLeaves<S>>::Interval,
    ) -> <LocalEffects as EffectLeaves<A>>::Interval {
        Box::new(move || self(interval()))
    }
}

/// Reduces owner-local State and Action values synchronously.
///
/// Mutable captures need no `Send` or `Sync`. Reduction runs on the actor thread.
/// Blocking reduction prevents cancellation and other work on that thread.
///
/// Every reducer also implements [`Feature`], so Stores accept reducers directly.
/// Start with this trait for action-based inputs and results, including
/// asynchronous effects. Use [`Feature`] directly when [`Task`] work needs
/// typed reads or updates of current state between awaits. This choice is
/// separate from the choice of owner-thread execution.
pub trait Reducer {
    /// Actor-owned state.
    type State;

    /// Actions admitted to the actor.
    type Action;

    /// Mutates state and returns causal work.
    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        context: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action>;
}

/// Creates an owner-local reducer from a closure.
pub struct Reduce<S, A, F> {
    /// Owned callback invoked synchronously for each reduction.
    run: F,
    /// Names the domain without owning state or actions or imposing their auto traits.
    marker: std::marker::PhantomData<fn(S, A)>,
}

impl<S, A, F> std::fmt::Debug for Reduce<S, A, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reduce").finish_non_exhaustive()
    }
}

impl<S, A, F> Reduce<S, A, F> {
    /// Wraps a synchronous reducing closure.
    pub fn new(run: F) -> Self {
        Self {
            run,
            marker: std::marker::PhantomData,
        }
    }
}

impl<S, A, F> Reducer for Reduce<S, A, F>
where
    F: FnMut(&mut S, &A, &mut ReduceContext<'_>) -> Effect<A>,
{
    type State = S;
    type Action = A;

    fn reduce(&mut self, state: &mut S, action: &A, context: &mut ReduceContext<'_>) -> Effect<A> {
        (self.run)(state, action, context)
    }
}

/// Reduces owner-local values and declares typed causal tasks.
///
/// Reductions are synchronous. Effect and task factories are retained as owned
/// declarations and start after commit, when the runtime polls their bodies.
///
/// [`Reducer`] implements this trait automatically for action-and-effect logic.
/// A direct implementation can also declare tasks with typed state access.
/// Implement either trait on a type, not both. Both use the same Store constructors.
///
/// Start with [`Reducer`] when effects return result actions. Use this trait
/// directly when a task needs current state between awaits. Reads and updates
/// still run through the owner-thread actor and can fail after authority ends.
/// Neither callback can suspend or retain borrowed state across an await.
/// Reducer-only combinators require [`Reducer`]; installed children accept
/// either form. Non-`Send` captures do not remove the owned `'static` bounds
/// on work retained by a Store.
pub trait Feature {
    /// Actor-owned state.
    type State;

    /// Actions admitted to the actor.
    type Action;

    /// Mutates state and appends causal work to this transaction.
    fn update(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        context: &mut FeatureContext<'_, Self::State, Self::Action>,
    );

    /// Returns the same state changes and work for root Store dispatch.
    ///
    /// Root Stores use this hook. Mounted features use [`Self::update`].
    /// Feature authors implement `update`. RCA uses this hook to adapt reducers.
    ///
    /// Overrides must preserve the state changes, work order and panic behaviour
    /// of `update`. Reducers return their effect without a temporary feature context.
    ///
    /// # Panics
    ///
    /// Propagates an update or reducer panic.
    #[doc(hidden)]
    fn reduce_for_store<'deps>(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        context: ReduceContext<'deps>,
    ) -> StoreReduction<'deps, Self::State, Self::Action> {
        let mut context = FeatureContext::new(context);
        self.update(state, action, &mut context);
        std::ops::ControlFlow::Continue(context)
    }
}

/// Distinguishes an effect-only callback from an owned feature work collection.
type StoreReduction<'deps, S, A> = std::ops::ControlFlow<Effect<A>, FeatureContext<'deps, S, A>>;

/// Collects owner-local work during one reduction.
pub struct FeatureContext<'a, S, A> {
    /// Borrowed dependencies, scope authority and synchronous transaction services.
    reducer: ReduceContext<'a>,
    /// Owned nonempty effects and tasks, kept in declaration order until transfer.
    work: Work<Effect<A>, Task<S, A>>,
}

impl<S, A> std::fmt::Debug for FeatureContext<'_, S, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeatureContext").finish_non_exhaustive()
    }
}

impl<'a, S, A> FeatureContext<'a, S, A> {
    /// Borrows one reduction's services and starts with no registered work.
    pub(super) fn new(reducer: ReduceContext<'a>) -> Self {
        Self {
            reducer,
            work: Work::default(),
        }
    }

    /// Releases synchronous context borrows and transfers owned work to the interpreter.
    pub(super) fn into_work(self) -> Work<Effect<A>, Task<S, A>> {
        self.work
    }

    /// Returns the synchronous dependency and issue-reporting context.
    pub fn reducer_context(&mut self) -> &mut ReduceContext<'a> {
        &mut self.reducer
    }

    /// Changes a direct child's input admission without ending its lifetime.
    ///
    /// # Errors
    ///
    /// Rejects a foreign, stale or non-child gate before changing admission.
    pub fn set_input_open(
        &mut self,
        gate: &crate::InputGate,
        open: bool,
    ) -> Result<(), crate::TaskAccessError> {
        self.reducer.set_input_open(gate, open)
    }

    /// Appends an effect to this transaction's ordered work.
    pub fn effect(&mut self, effect: Effect<A>) {
        if !effect.is_none() {
            self.work.push(WorkItem::Effect(effect));
        }
    }

    /// Appends a typed task to this transaction's ordered work.
    pub fn task(&mut self, task: Task<S, A>) {
        self.work.push(WorkItem::Task(task));
    }
}

impl<R: Reducer + ?Sized> Feature for R {
    type State = R::State;
    type Action = R::Action;

    fn update(
        &mut self,
        state: &mut R::State,
        action: &R::Action,
        context: &mut FeatureContext<'_, R::State, R::Action>,
    ) {
        let effect = Reducer::reduce(self, state, action, context.reducer_context());
        context.effect(effect);
    }

    #[doc(hidden)]
    fn reduce_for_store<'deps>(
        &mut self,
        state: &mut R::State,
        action: &R::Action,
        mut context: ReduceContext<'deps>,
    ) -> StoreReduction<'deps, R::State, R::Action> {
        std::ops::ControlFlow::Break(Reducer::reduce(self, state, action, &mut context))
    }
}

/// Owns a local feature and adapts its context to the common reduction driver.
pub(super) struct Driver<F>(pub(super) F);

impl<S: 'static, A: 'static, F: Feature<State = S, Action = A>> ReduceDriver<S, A> for Driver<F> {
    type Effect = Effect<A>;
    type Task = Task<S, A>;
    type RootRegistrar = super::transaction::RootRegistrar<S, A, Local>;

    fn reduce(
        &mut self,
        state: &mut S,
        action: &A,
        context: ReduceContext<'_>,
    ) -> crate::feature::RootWork<Self::Effect, Self::Task, Self::RootRegistrar> {
        match Feature::reduce_for_store(&mut self.0, state, action, context) {
            std::ops::ControlFlow::Break(effect) => {
                if effect.is_none() {
                    crate::feature::RootWork::Empty
                } else {
                    crate::feature::RootWork::Effect(effect)
                }
            }
            std::ops::ControlFlow::Continue(context) => crate::feature::RootWork::new(
                context.into_work(),
                <Local as Execution<S, A>>::ROOT_REGISTRAR,
            ),
        }
    }
}

impl<S, A> Carriers<S, A> for Local {
    #[cfg(feature = "test-util")]
    type OutputAnchor = std::rc::Weak<dyn std::any::Any>;
    type Runtime = crate::runtime::local::Runtime;
    type RootRead = dyn super::read::ReadCommand<S>;
    type CheckedRead = dyn super::read::CheckedReadCommand<S>;
    type HandleSelector = dyn super::scope::HandleSelector<S>;
    type ObservationEntry = dyn super::observation::ErasedObservation<S>;
    type ObservationCommand = dyn super::observation::local::ObservationCommand<S>;
    type OperationMetadata = std::rc::Rc<dyn super::operation::OperationMetadata>;
    type Acquire = dyn super::mount::AcquireCall;
    type Fold = dyn super::fold::FoldCall<S, A, Self>;
    type Mount = dyn super::mount::MountDeclaration<S, A, Local>;
    type Future = LocalFuture;
    type Context = TaskContext<S, A>;
    type Effects = LocalEffects;
    type Task = Task<S, A>;
    type RootInitialCallback =
        Box<dyn for<'a> FnMut(&S, crate::ReduceContext<'a>) -> Option<Self::Task>>;
    type RootReaction = super::reaction::LocalHook<S, A>;
    type RootConfiguration = Box<dyn FnMut(&S) -> u64>;
    type Driver = dyn ReduceDriver<
            S,
            A,
            Effect = Effect<A>,
            Task = Task<S, A>,
            RootRegistrar = super::transaction::RootRegistrar<S, A, Self>,
        >;
    type Read = dyn ReadCall<S>;
    type ReadInput = dyn ReadInput<S>;

    fn into_read(input: Box<Self::ReadInput>) -> Box<Self::Read> {
        input
    }

    type Update = dyn UpdateCall<S, Reply = LocalReply>;
    type Reply = LocalReply;
    type Terminal = dyn FnOnce(S);

    #[cfg(feature = "diagnostics")]
    type LifecycleSink = dyn FnMut(&crate::diagnostics::LifecycleEvent);

    #[cfg(feature = "diagnostics")]
    fn lifecycle_sink(
        sink: &mut Self::LifecycleSink,
    ) -> &mut dyn FnMut(&crate::diagnostics::LifecycleEvent) {
        sink
    }

    #[cfg(feature = "test-util")]
    type Query = dyn FnOnce(&S);
    type Mounted = dyn super::mounted::MountedCall<S, A, Self>;
    type Output = dyn super::output::OutputCall<S, A, Self>;
    type MountedWork = dyn super::mounted::MountedWork<S, A, Self>;
    type Deferred = dyn super::mounted::DeferredProgram<S, A, Self>;
    type Timer = dyn super::mounted::RoutedTimer<S, A, Self>;
    type Node = dyn super::mounted::InstalledNode;
}

impl<S: 'static, A: 'static> Execution<S, A> for Local {
    type TaskRun = super::task_context::local::TaskRun<S, A>;

    const ROOT_REGISTRAR: super::transaction::RootRegistrar<S, A, Self> =
        super::transaction::RootRegistrar {
            invoke: super::transaction::register_root_task::<S, A, Self>,
        };

    fn now(runtime: &Self::Runtime) -> crate::MonotonicInstant {
        runtime.now()
    }

    fn yield_now(runtime: &Self::Runtime) -> Self::Future {
        runtime.yield_now()
    }

    fn sleep_until(runtime: &Self::Runtime, deadline: crate::MonotonicInstant) -> Self::Future {
        runtime.sleep_until(deadline)
    }

    fn spawn(runtime: &Self::Runtime, future: Self::Future) {
        runtime.spawn(future);
    }

    fn observe(
        command: Box<Self::ObservationCommand>,
        state: &S,
        registry: &mut super::observation::ObservationRegistryCore<S, Self::ObservationEntry>,
        version: u64,
        scope: super::scope::ScopeToken,
        handle: Option<super::scope::WeakHandleScope>,
        validation: &super::scope::SelectedChild<'_>,
    ) {
        command.execute(state, registry, version, scope, handle, validation);
    }

    fn task_parts(task: Self::Task) -> (Self::TaskRun, super::task_context::TaskDeclarations) {
        task.into_parts()
    }

    fn context(
        ingress: Weak<CommandIngress<Command<S, A, Self>>>,
        scope: super::scope::ScopeToken,
        provenance: Provenance,
        authority: ScopeAuthority,
    ) -> Self::Context {
        TaskContext::new(ingress, scope, provenance, authority)
    }

    #[expect(
        clippy::inline_always,
        reason = "measured out-of-line forwarding adds work to every local task registration"
    )]
    #[inline(always)]
    fn register_task(
        registry: &mut TaskRegistry,
        prepared: PreparedTask,
        task: Self::TaskRun,
        context: Self::Context,
    ) -> Self::Future {
        registry.register_local(prepared, move |_| task(context))
    }

    fn register_effect(
        registry: &mut TaskRegistry,
        prepared: PreparedTask,
        leaf: EffectLeaf<A, LocalEffects>,
        ingress: Weak<CommandIngress<Command<S, A, Self>>>,
        provenance: Provenance,
    ) -> Self::Future {
        let sender =
            move |authority| move |action| send_effect_action(&ingress, &authority, action);

        match leaf {
            EffectLeaf::Send(action) => {
                let send = sender(provenance);
                registry.register_local(prepared, move |_| async move {
                    let _ = send(action).await;
                })
            }
            EffectLeaf::Run(operation) => {
                let sender = EffectSender::new(sender(provenance));
                registry.register_local(prepared, move |_| async move {
                    operation(sender).await;
                })
            }
            EffectLeaf::Fallible(operation) => {
                // Sending and failure routing each retain the same authority.
                let sender = EffectSender::new(sender(provenance.clone()));
                registry.register_local(prepared, move |registration| {
                    let cancellation = registration.handle();
                    async move {
                        operation(sender, provenance, cancellation).await;
                    }
                })
            }
            EffectLeaf::Future(future) => {
                let send = sender(provenance);
                registry.register_local(prepared, move |_| async move {
                    if let Some(action) = future.await {
                        let _ = send(action).await;
                    }
                })
            }
        }
    }
}

/// Attempts causal admission immediately, allocating a wait only for a full mailbox.
///
/// The waiting branch retains ingress until admission, then releases it before
/// awaiting commit. Cancelled or stopped authority never creates that future.
fn send_effect_action<S: 'static, A: 'static>(
    ingress: &Weak<CommandIngress<Command<S, A, Local>>>,
    provenance: &Provenance,
    action: A,
) -> SendFuture {
    match admit_effect_action::<S, A, Local>(ingress, provenance, action) {
        EffectAdmission::Receiving(receive) => EffectSendFuture::Receiving(receive),
        EffectAdmission::Cancelled => EffectSendFuture::Cancelled,
        EffectAdmission::Stopped => EffectSendFuture::StoreStopped,
        EffectAdmission::Full {
            ingress,
            command,
            receive,
        } => EffectSendFuture::Admitting(Box::pin(async move {
            ingress
                .send(command)
                .await
                .map_err(|_closed| EffectSendError::store_stopped())?;
            drop(ingress);
            Ok(receive)
        })),
    }
}

#[cfg(test)]
ordinary_test_items! {
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use super::{Effect, Feature, FeatureContext, Reduce, Reducer, WorkItem};
    use crate::store::scope::{ScopeRegistry, ScopeTransitionBatch};
    use crate::{DependencyValues, MonotonicInstant, ReduceContext};

    #[test]
    fn tagged_update_preserves_direct_feature_order_and_unwind() {
        use std::cell::Cell;
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::rc::Rc;

        struct Capture(Rc<Cell<usize>>);

        impl Drop for Capture {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        struct Direct {
            drops: Rc<Cell<usize>>,
            panic: bool,
        }

        impl Feature for Direct {
            type State = usize;
            type Action = usize;

            fn update(
                &mut self,
                state: &mut usize,
                action: &usize,
                context: &mut FeatureContext<'_, usize, usize>,
            ) {
                *state += action;
                context.effect(Effect::send(1));
                let capture = Capture(Rc::clone(&self.drops));
                context.task(super::Task::run(move |_| async move {
                    drop(capture);
                }));
                context.effect(Effect::send(2));
                assert!(!self.panic, "direct feature panic");
            }
        }

        for owned in [false, true] {
            for panic in [false, true] {
                let drops = Rc::new(Cell::new(0));
                let mut feature = Direct {
                    drops: Rc::clone(&drops),
                    panic,
                };
                let mut dependencies = DependencyValues::new();
                let (_lifecycle, mut scopes) = ScopeRegistry::for_test();
                let mut transitions = ScopeTransitionBatch::default();
                let context = ReduceContext::new(
                    &mut dependencies,
                    MonotonicInstant::ZERO,
                    &mut scopes,
                    &mut transitions,
                );
                let mut state = 3;
                let result = catch_unwind(AssertUnwindSafe(|| {
                    let feature: &mut dyn Feature<State = usize, Action = usize> = &mut feature;
                    if owned {
                        match Feature::reduce_for_store(feature, &mut state, &4, context) {
                            std::ops::ControlFlow::Continue(context) => context.into_work(),
                            std::ops::ControlFlow::Break(_) => {
                                panic!("direct feature must retain its work");
                            }
                        }
                    } else {
                        let mut context = FeatureContext::new(context);
                        Feature::update(feature, &mut state, &4, &mut context);
                        context.into_work()
                    }
                }));
                assert_eq!(state, 7);
                assert!(transitions.is_empty());
                if panic {
                    let payload = result.err().expect("direct feature must panic");
                    assert_eq!(payload.downcast_ref::<&str>(), Some(&"direct feature panic"));
                } else {
                    let mut items = result.unwrap().into_iter();
                    assert!(matches!(items.next(), Some(WorkItem::Effect(effect))
                        if matches!(effect.program, crate::effect::Program::Send(1))));
                    assert!(matches!(items.next(), Some(WorkItem::Task(_))));
                    assert!(matches!(items.next(), Some(WorkItem::Effect(effect))
                        if matches!(effect.program, crate::effect::Program::Send(2))));
                    assert!(items.next().is_none());
                }
                assert_eq!(drops.get(), 1);
            }
        }
    }

    #[test]
    fn tagged_update_matches_reducer_effect_none_and_panic() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        for owned in [false, true] {
            for mode in 0..3 {
                let reports = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count = std::sync::Arc::clone(&reports);
                let reporter = crate::IssueReporter::new(move |_| {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                });
                let mut feature = Reduce::new(
                    move |state: &mut usize, action: &usize, context: &mut ReduceContext<'_>| {
                        *state += action;
                        context
                            .issue_reporter()
                            .report(crate::Issue::new("tag", "observed"))
                            .unwrap();
                        assert!(mode != 2, "reducer panic");
                        if mode == 0 {
                            Effect::none()
                        } else {
                            Effect::send(9)
                        }
                    },
                );
                let mut dependencies = DependencyValues::new();
                let (_lifecycle, mut scopes) = ScopeRegistry::for_test();
                let mut transitions = ScopeTransitionBatch::default();
                let context = ReduceContext::new(
                    &mut dependencies,
                    MonotonicInstant::ZERO,
                    &mut scopes,
                    &mut transitions,
                )
                .with_issue_reporter(reporter);
                let mut state = 2;
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if owned {
                        match Feature::reduce_for_store(&mut feature, &mut state, &3, context) {
                            std::ops::ControlFlow::Break(effect) => {
                                let mut work = crate::feature::Work::default();
                                if !matches!(effect.program, crate::effect::Program::None) {
                                    work.push(WorkItem::Effect(effect));
                                }
                                work
                            }
                            std::ops::ControlFlow::Continue(_) => {
                                panic!("reducer must return its effect");
                            }
                        }
                    } else {
                        let mut context = FeatureContext::new(context);
                        Feature::update(&mut feature, &mut state, &3, &mut context);
                        context.into_work()
                    }
                }));
                assert_eq!(state, 5);
                assert_eq!(reports.load(std::sync::atomic::Ordering::SeqCst), 1);
                assert_eq!(std::sync::Arc::strong_count(&reports), 1);
                assert!(transitions.is_empty());
                if mode == 2 {
                    let payload = result.err().expect("reducer must panic");
                    assert_eq!(payload.downcast_ref::<&str>(), Some(&"reducer panic"));
                } else {
                    let mut items = result.unwrap().into_iter();
                    if mode == 1 {
                        assert!(matches!(items.next(), Some(WorkItem::Effect(effect))
                            if matches!(effect.program, crate::effect::Program::Send(9))));
                    }
                    assert!(items.next().is_none());
                }
            }
        }
    }

    #[test]
    fn reducer_is_a_feature_with_borrowed_owner_local_values() {
        let calls = Cell::new(0);
        let value = Rc::new(Cell::new(2));
        let amount = 3;
        let mut state = &value;
        let mut reducer = Reduce::new(
            |state: &mut &Rc<Cell<usize>>, action: &usize, _: &mut ReduceContext<'_>| {
                calls.set(calls.get() + 1);
                state.set(state.get() + *action);
                Effect::send(*action)
            },
        );

        let mut dependencies = DependencyValues::new();
        let (_lifecycle, mut scopes) = ScopeRegistry::for_test();
        let mut transitions = ScopeTransitionBatch::default();
        let mut context = ReduceContext::new(
            &mut dependencies,
            MonotonicInstant::ZERO,
            &mut scopes,
            &mut transitions,
        );

        let effect = reducer.reduce(&mut state, &amount, &mut context);
        assert!(matches!(effect.program, crate::effect::Program::Send(action) if action == amount));

        let mut context = FeatureContext::new(context);
        reducer.update(&mut state, &amount, &mut context);
        let erased: &mut dyn Reducer<State = &Rc<Cell<usize>>, Action = usize> = &mut reducer;
        erased.update(&mut state, &amount, &mut context);
        context.effect(Effect::none());
        let mut work = context.into_work().into_iter();

        assert_eq!(calls.get(), 3);
        assert_eq!(state.get(), 11);
        assert!(matches!(work.next(), Some(WorkItem::Effect(effect))
            if matches!(effect.program, crate::effect::Program::Send(action) if action == amount)));
        assert!(matches!(work.next(), Some(WorkItem::Effect(effect))
            if matches!(effect.program, crate::effect::Program::Send(action) if action == amount)));
        assert!(work.next().is_none());
        assert!(transitions.is_empty());
    }
}
}
