//! Checks document identity and independent progress after structural removal and replacement.

use super::*;

#[test]
fn same_session_snapshot_rejects_aborted_replacement_without_pending_load() {
    /// Routes old producer delivery through a live session after replacing its state.
    enum ParentAction {
        /// Forwards an ordinary document action.
        Document(SharedDocumentAction<u32>),
        /// Replaces the state without replacing its session, then aborts it.
        ReplaceAndAbort,
    }
    /// Keeps the same interpreter alive while replacing and aborting document state.
    struct Parent(SharedDocument<u32>);
    impl Reducer for Parent {
        type State = SharedDocumentState<u32>;
        type Action = ParentAction;

        fn reduce(
            &mut self,
            state: &mut Self::State,
            action: &Self::Action,
            context: &mut ReduceContext<'_>,
        ) -> Effect<Self::Action> {
            match action {
                ParentAction::Document(action) => self
                    .0
                    .reduce(state, action, context)
                    .map(ParentAction::Document),
                ParentAction::ReplaceAndAbort => {
                    *state = self.0.state(17);
                    self.0
                        .reduce(state, &SharedDocumentAction::abort(), context)
                        .map(ParentAction::Document)
                }
            }
        }
    }

    let runtime = DeterministicRuntime::with_step_budget(128);
    let (state, reducer) = SharedDocument::new(7, Memory::new(), Binary);
    let session = reducer.session();
    let store = Store::new(state, Parent(reducer), runtime.runtime());
    let route = store.scope(
        StatePath::new(|state: &SharedDocumentState<u32>| state, |state| state),
        ActionPath::new(
            |action: &ParentAction| match action {
                ParentAction::Document(action) => Some(action),
                ParentAction::ReplaceAndAbort => None,
            },
            ParentAction::Document,
        ),
    );
    let owner = SharedDocumentOwner::new(route, |value| *value, session);
    block_on(runtime.run(async {
        let mut endpoint = None;
        let subscription = owner
            .observe_snapshots::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(BackendSnapshot {
                        revision: None,
                        bytes: Some(7_u32.to_le_bytes().to_vec()),
                    }),
                    || {},
                    std::future::ready(Ok(())),
                )
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert!(subscription.status().is_active());
        assert_eq!(store.read(|state| *state.value()).await.unwrap(), 7);

        let _ = store.send(ParentAction::ReplaceAndAbort).await.unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(
            store
                .read(|state| (*state.value(), state.document().is_aborted(), state.is_loading()))
                .await
                .unwrap(),
            (17, true, false)
        );
        endpoint
            .as_ref()
            .unwrap()
            .publish(SharedUpdate::Present(BackendSnapshot {
                revision: None,
                bytes: Some(99_u32.to_le_bytes().to_vec()),
            }))
            .unwrap();
        runtime.run_until_stalled().unwrap();
        let observed = store
            .read(|state| (*state.value(), state.document().is_aborted(), state.is_loading()))
            .await
            .unwrap();
        let status = subscription.status();
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();

        assert_eq!(observed.0, 17, "an aborted document must retain its value");
        assert!(observed.1);
        assert!(
            status.is_cancelled(),
            "snapshot delivery into an aborted replacement must resolve as cancellation; state={observed:?}, status={status:?}"
        );
        assert!(!observed.2, "rejected snapshot must not leave a pending load");
    }))
    .unwrap();
}

/// A named action route whose selectors do not capture a test's local state.
type TestActionPath<Parent, Child> =
    ActionPath<Parent, Child, fn(&Parent) -> Option<&Child>, fn(Child) -> Parent>;

/// A required-state route used by the document and stack fixtures.
type TestStatePath<Parent, Child> =
    StatePath<Parent, Child, fn(&Parent) -> &Child, fn(&mut Parent) -> &mut Child>;

/// An enum-case route that can lose and regain a child at the same logical path.
type TestCasePath<Parent, Child> = CaseStatePath<
    Parent,
    Child,
    fn(&Parent) -> Option<&Child>,
    fn(&mut Parent) -> Option<&mut Child>,
>;

/// Documents whose public keys can be reused after removing their previous instances.
type DocumentRows = KeyedState<u8, SharedDocumentState<u32, u64>>;

/// Selects the whole keyed collection without hiding its generation checks.
type DocumentRowsPath = KeyedStatePath<
    DocumentRows,
    u8,
    SharedDocumentState<u32, u64>,
    fn(&DocumentRows) -> &DocumentRows,
    fn(&mut DocumentRows) -> &mut DocumentRows,
>;

/// A document action addressed to one exact keyed child instance.
type DocumentRowAction = KeyedAction<u8, SharedDocumentAction<u32, u64>>;

/// Extracts child actions while leaving collection edits to the parent reducer.
type DocumentRowActionPath = KeyedActionPath<
    KeyedDocumentAction,
    u8,
    SharedDocumentAction<u32, u64>,
    fn(&KeyedDocumentAction) -> Option<&DocumentRowAction>,
    fn(DocumentRowAction) -> KeyedDocumentAction,
>;

/// Documents with stack identities that can be removed and reused.
type DocumentStack = StackState<SharedDocumentState<u32, u64>>;

/// Separates child delivery from parent-controlled removal and replacement.
enum OptionalDocumentAction {
    /// Routes work to the current child instance.
    Child(SharedDocumentAction<u32, u64>),
    /// Ends the current child instance.
    Remove,
    /// Installs the explicitly prepared replacement, not the removed instance.
    Reinsert,
}

/// Replaces optional child state while the composed child interpreter stays alive.
struct OptionalDocumentParent {
    /// One replacement state whose separate resource remains owned by the scenario.
    replacement: Option<SharedDocumentState<u32, u64>>,
}

impl Reducer for OptionalDocumentParent {
    type State = Option<SharedDocumentState<u32, u64>>;
    type Action = OptionalDocumentAction;

    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        _: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        match action {
            OptionalDocumentAction::Remove => *state = None,
            OptionalDocumentAction::Reinsert => {
                *state = Some(self.replacement.take().expect("one explicit replacement"));
            }
            OptionalDocumentAction::Child(_) => {}
        }
        Effect::none()
    }
}

/// Routes child actions without turning removal or replacement into child work.
fn optional_document_action()
-> TestActionPath<OptionalDocumentAction, SharedDocumentAction<u32, u64>> {
    ActionPath::new(
        |action: &OptionalDocumentAction| match action {
            OptionalDocumentAction::Child(action) => Some(action),
            OptionalDocumentAction::Remove | OptionalDocumentAction::Reinsert => None,
        },
        OptionalDocumentAction::Child,
    )
}

// Catches both same-logical-child ABA admission and an already started physical
// load completing after removal. The retained owner never renews generation.
#[test]
fn optional_document_removal_reinsert_rejects_old_producer_and_old_key() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let fresh_backend = Memory::new();
    let (replacement, fresh_resource) =
        SharedDocument::revisioned(40, fresh_backend.clone(), Binary);
    let fresh_session = fresh_resource.session();
    let reducer = OptionalDocumentParent {
        replacement: Some(replacement),
    }
    .if_some(
        OptionalStatePath::new(Option::as_ref, Option::as_mut),
        optional_document_action(),
        reducer,
    );
    let store = Store::new(Some(state), reducer, runtime.runtime());
    block_on(runtime.run(async {
        let route = store
            .scope_some(
                OptionalStatePath::new(Option::as_ref, Option::as_mut),
                optional_document_action(),
            )
            .await
            .unwrap();
        let owner = SharedDocumentOwner::new(route, |value: &u32| *value, session.clone());
        let key = owner.key(SharedKeyIdentity::new::<Binary>("optional-old", "binary"));
        let original = cached_value(&runtime, &backend, &owner, "optional-reader", 7).await;
        let mut endpoint = None;
        let subscription = owner
            .observe_changes::<StorageError, _, _, _>(|producer| {
                endpoint = Some(producer);
                (SharedUpdate::Present(()), || {}, std::future::ready(Ok(())))
            })
            .unwrap();
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        let _ = store.send(OptionalDocumentAction::Remove).await.unwrap();
        let _ = store.send(OptionalDocumentAction::Reinsert).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(3, 99)));
        runtime.run_until_stalled().unwrap();
        assert!(
            endpoint
                .unwrap()
                .publish(SharedUpdate::Present(()))
                .is_err()
        );
        assert!(subscription.status().error().unwrap().is_ended());
        assert!(
            key.load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        assert_eq!(
            store
                .read(|state| *state.as_ref().unwrap().value())
                .await
                .unwrap(),
            40
        );
        // Registration after retirement must expose either immediate admission
        // failure or the later actor-side rejection through its own typed guard.
        match owner.observe_changes::<StorageError, _, _, _>(|_| {
            (SharedUpdate::Present(()), || {}, std::future::ready(Ok(())))
        }) {
            Err(error) => assert!(error.is_ended()),
            Ok(late) => {
                runtime.run_until_stalled().unwrap();
                assert!(late.status().error().unwrap().is_ended());
            }
        }
        assert!(backend.state.lock().unwrap().loads.is_empty());
        owner.close().await.unwrap();
        let fresh = SharedDocumentOwner::new(
            store
                .scope_some(
                    OptionalStatePath::new(Option::as_ref, Option::as_mut),
                    optional_document_action(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            fresh_session,
        );
        let fresh_reader =
            fresh_load_and_save(&runtime, &fresh_backend, &fresh, "optional-fresh").await;
        assert_eq!(original.read(|value| *value).unwrap(), 7);
        assert_eq!(fresh_reader.read(|value| *value).unwrap(), 42);
        fresh.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

/// Allows the same enum case to return with a different document instance.
enum CaseDocumentState {
    /// No document is mounted at this case path.
    Off,
    /// Boxes the current document to keep the enum's inline representation small.
    On(Box<SharedDocumentState<u32, u64>>),
}

/// Re-enters the document case with explicit replacement state.
struct CaseDocumentParent {
    /// Transferred once when the scenario re-enters the active case.
    replacement: Option<SharedDocumentState<u32, u64>>,
}

impl Reducer for CaseDocumentParent {
    type State = CaseDocumentState;
    type Action = OptionalDocumentAction;
    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        _: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        match action {
            OptionalDocumentAction::Remove => *state = CaseDocumentState::Off,
            OptionalDocumentAction::Reinsert => {
                *state = CaseDocumentState::On(Box::new(
                    self.replacement.take().expect("one explicit replacement"),
                ));
            }
            OptionalDocumentAction::Child(_) => {}
        }
        Effect::none()
    }
}

/// Selects only the active enum case, retaining the composed route's lifetime checks.
fn case_document_state() -> TestCasePath<CaseDocumentState, SharedDocumentState<u32, u64>> {
    CaseStatePath::new(
        |state: &CaseDocumentState| match state {
            CaseDocumentState::On(state) => Some(state),
            CaseDocumentState::Off => None,
        },
        |state: &mut CaseDocumentState| match state {
            CaseDocumentState::On(state) => Some(state),
            CaseDocumentState::Off => None,
        },
    )
}

// Catches a retained Document attachment retargeting the same enum case after ABA.
#[test]
fn case_document_reentry_rejects_old_load_and_preserves_replacement() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (state, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let session = reducer.session();
    let fresh_backend = Memory::new();
    let (replacement, fresh_resource) =
        SharedDocument::revisioned(40, fresh_backend.clone(), Binary);
    let fresh_session = fresh_resource.session();
    let store = Store::new(
        CaseDocumentState::On(Box::new(state)),
        CaseDocumentParent {
            replacement: Some(replacement),
        }
        .if_case(case_document_state(), optional_document_action(), reducer),
        runtime.runtime(),
    );
    block_on(runtime.run(async {
        let route = store
            .scope_case(case_document_state(), optional_document_action())
            .await
            .unwrap();
        let owner = SharedDocumentOwner::new(route, |value: &u32| *value, session.clone());
        let key = owner.key(SharedKeyIdentity::new::<Binary>("case-old", "binary"));
        let original = cached_value(&runtime, &backend, &owner, "case-reader", 7).await;
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        let _ = store.send(OptionalDocumentAction::Remove).await.unwrap();
        let _ = store.send(OptionalDocumentAction::Reinsert).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(3, 99)));
        runtime.run_until_stalled().unwrap();
        assert!(load.await.unwrap_err().is_ended());
        assert!(
            key.load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        assert_eq!(
            store
                .read(|state| match state {
                    CaseDocumentState::On(state) => *state.value(),
                    CaseDocumentState::Off => panic!("case was restored"),
                })
                .await
                .unwrap(),
            40
        );
        owner.close().await.unwrap();
        let fresh = SharedDocumentOwner::new(
            store
                .scope_case(case_document_state(), optional_document_action())
                .await
                .unwrap(),
            |value: &u32| *value,
            fresh_session,
        );
        let fresh_reader =
            fresh_load_and_save(&runtime, &fresh_backend, &fresh, "case-fresh").await;
        assert_eq!(original.read(|value| *value).unwrap(), 7);
        assert_eq!(fresh_reader.read(|value| *value).unwrap(), 42);
        fresh.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

/// Distinguishes instance-qualified child work from reuse of a public row key.
enum KeyedDocumentAction {
    /// Carries a document action for one existing child instance.
    Row(KeyedAction<u8, SharedDocumentAction<u32, u64>>),
    /// Removes the current instance and creates a new one with the same public key.
    Recreate(u8),
}

/// Reuses a public row key without retaining the old instance's state.
struct KeyedDocumentParent {
    /// Explicit state transferred into the recreated row.
    replacement: Option<SharedDocumentState<u32, u64>>,
}

impl Reducer for KeyedDocumentParent {
    type State = KeyedState<u8, SharedDocumentState<u32, u64>>;
    type Action = KeyedDocumentAction;
    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        _: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        if let KeyedDocumentAction::Recreate(id) = action {
            state.remove(id);
            state.insert(
                *id,
                self.replacement.take().expect("one explicit replacement"),
            );
        }
        Effect::none()
    }
}

/// Exposes the collection to the composed child reducer without copying its rows.
fn keyed_document_state() -> DocumentRowsPath {
    KeyedStatePath::new(
        |state: &KeyedState<u8, SharedDocumentState<u32, u64>>| state,
        |state| state,
    )
}

/// Preserves each child action's instance identity through the parent route.
fn keyed_document_action() -> DocumentRowActionPath {
    KeyedActionPath::new(
        |action: &KeyedDocumentAction| match action {
            KeyedDocumentAction::Row(action) => Some(action),
            KeyedDocumentAction::Recreate(_) => None,
        },
        KeyedDocumentAction::Row,
    )
}

// Catches raw-ID attachment reuse and overbroad load cancellation affecting a sibling.
#[test]
fn keyed_document_replacement_retires_old_key_without_cancelling_sibling_load() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (first, reducer) = SharedDocument::revisioned(7, backend.clone(), Binary);
    let second = reducer.state(20);
    let replacement = reducer.state(40);
    let session = reducer.session();
    let store = Store::new(
        [(1, first), (2, second)].into_iter().collect(),
        KeyedDocumentParent {
            replacement: Some(replacement),
        }
        .for_each(keyed_document_state(), keyed_document_action(), reducer),
        runtime.runtime(),
    );
    block_on(runtime.run(async {
        let old = SharedDocumentOwner::new(
            store
                .scope_keyed(keyed_document_state(), keyed_document_action(), 1)
                .await
                .unwrap(),
            |value: &u32| *value,
            session.clone(),
        );
        let sibling = SharedDocumentOwner::new(
            store
                .scope_keyed(keyed_document_state(), keyed_document_action(), 2)
                .await
                .unwrap(),
            |value: &u32| *value,
            session.clone(),
        );
        let old_key = old.key(SharedKeyIdentity::new::<Binary>("row1", "binary"));
        let sibling_key = sibling.key(SharedKeyIdentity::new::<Binary>("row2", "binary"));
        let mut old_load = Box::pin(old_key.load(SharedLoadContext::UserInitiated));
        let mut sibling_load = Box::pin(sibling_key.load(SharedLoadContext::UserInitiated));
        assert!(
            old_load
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            sibling_load
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 2);
        let _ = store.send(KeyedDocumentAction::Recreate(1)).await.unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(3, 99)));
        backend.complete(0, Ok(present(4, 23)));
        runtime.run_until_stalled().unwrap();
        assert!(old_load.await.unwrap_err().is_ended());
        assert_eq!(sibling_load.await.unwrap(), Some(23));
        assert_eq!(
            store
                .read(|state| (
                    *state.get(&1).unwrap().value(),
                    *state.get(&2).unwrap().value()
                ))
                .await
                .unwrap(),
            (40, 23)
        );
        assert!(
            old_key
                .load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        sibling.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

// Catches recreated child authority reaching an old cache binding, sibling
// cancellation, or logical producer cancellation discarding physical join debt.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps keyed replacement, explicit cache rebinding and both physical completion orders in one causal scenario"
)]
fn keyed_document_replacement_rebinds_cache_without_losing_retired_join_debt() {
    for producer_first in [false, true] {
        let runtime = DeterministicRuntime::new();
        let old_backend = Memory::new();
        let sibling_backend = Memory::new();
        let fresh_backend = Memory::new();
        let (old_state, interpreter) = SharedDocument::revisioned(7, old_backend.clone(), Binary);
        let old_session = interpreter.session();
        let (sibling_state, sibling_resource) =
            SharedDocument::revisioned(20, sibling_backend.clone(), Binary);
        let (replacement, fresh_resource) =
            SharedDocument::revisioned(40, fresh_backend.clone(), Binary);
        let store = Store::new(
            [(1, old_state), (2, sibling_state)].into_iter().collect(),
            KeyedDocumentParent {
                replacement: Some(replacement),
            }
            .for_each(keyed_document_state(), keyed_document_action(), interpreter),
            runtime.runtime(),
        );
        let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        block_on(runtime.run(async {
            let old = SharedDocumentOwner::new(
                store
                    .scope_keyed(keyed_document_state(), keyed_document_action(), 1)
                    .await
                    .unwrap(),
                |value: &u32| *value,
                old_session,
            );
            let sibling = SharedDocumentOwner::new(
                store
                    .scope_keyed(keyed_document_state(), keyed_document_action(), 2)
                    .await
                    .unwrap(),
                |value: &u32| *value,
                sibling_resource.session(),
            );
            let cache = SharedKeyCache::new();
            let identity = SharedKeyIdentity::new::<Binary>("chain02-row1", "binary");
            let old_key = old.key(identity.clone());
            let mut initial = Box::pin(cache.reader(old.key(identity.clone()), || 0));
            assert!(
                initial
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            old_backend.complete(0, Ok(present(1, 7)));
            let mut current = initial.await.unwrap();
            runtime.run_until_stalled().unwrap();
            let retained_old = current.clone();
            let surviving =
                cached_value(&runtime, &sibling_backend, &sibling, "chain02-row2", 20).await;

            let (join_completion, join) = controlled_future();
            let cancelling = Arc::clone(&cancellations);
            let mut endpoint = None;
            let subscription = old
                .observe_changes::<StorageError, _, _, _>(|producer| {
                    endpoint = Some(producer);
                    (
                        SharedUpdate::Present(()),
                        move || {
                            cancelling.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        },
                        async move { join.await.map_err(|_cause| StorageError(71))? },
                    )
                })
                .unwrap();
            let endpoint = endpoint.unwrap();
            runtime.run_until_stalled().unwrap();
            assert_eq!(old_backend.state.lock().unwrap().loads.len(), 1);
            assert!(subscription.status().is_active());

            let _ = store.send(KeyedDocumentAction::Recreate(1)).await.unwrap();
            runtime.run_until_stalled().unwrap();
            assert!(
                old_key
                    .load(SharedLoadContext::UserInitiated)
                    .await
                    .unwrap_err()
                    .is_ended()
            );
            assert!(subscription.status().error().unwrap().is_ended());
            assert!(matches!(
                endpoint.publish(SharedUpdate::Present(())),
                Err(SharedUpdate::Present(()))
            ));
            assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(surviving.read(|value| *value).unwrap(), 20);
            assert_eq!(retained_old.read(|value| *value).unwrap(), 7);

            let fresh = SharedDocumentOwner::new(
                store
                    .scope_keyed(keyed_document_state(), keyed_document_action(), 1)
                    .await
                    .unwrap(),
                |value: &u32| *value,
                fresh_resource.session(),
            );
            // Equal cache identities do not renew child authority. Reset lookup, then
            // explicitly rebind this reader; its earlier clone keeps the old reference.
            cache.reset().unwrap();
            let mut replacing =
                Box::pin(
                    cache.load_reader(&mut current, fresh.key(identity.clone()), |value| {
                        assert_eq!(*value, 7);
                        40
                    }),
                );
            assert!(
                replacing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            fresh_backend.complete(0, Ok(present(2, 42)));
            replacing.await.unwrap();
            runtime.run_until_stalled().unwrap();
            let hit = cache
                .reader(fresh.key(identity), || {
                    panic!("fresh binding must be cached")
                })
                .await
                .unwrap();
            assert_eq!(hit.read(|value| *value).unwrap(), 42);
            assert_eq!(current.read(|value| *value).unwrap(), 42);
            assert_eq!(retained_old.read(|value| *value).unwrap(), 7);
            assert_eq!(surviving.read(|value| *value).unwrap(), 20);
            assert_eq!(fresh_backend.state.lock().unwrap().revisioned_load_calls, 1);

            // Close must wait for both the old backend read and the producer's join.
            let mut closing = Box::pin(old.close());
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            runtime.run_until_stalled().unwrap();
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            // Each order isolates one debt: the other completion cannot finish close.
            let join_completion = if producer_first {
                join_completion.complete(Ok(())).unwrap();
                None
            } else {
                old_backend.complete(0, Ok(present(99, 99)));
                Some(join_completion)
            };
            runtime.run_until_stalled().unwrap();
            assert!(
                closing
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert_eq!(
                store
                    .read(|state| (
                        *state.get(&1).unwrap().value(),
                        state.get(&1).unwrap().backend_revision().copied(),
                        *state.get(&2).unwrap().value(),
                        state.get(&2).unwrap().backend_revision().copied(),
                    ))
                    .await
                    .unwrap(),
                (42, Some(2), 20, Some(1))
            );
            assert_eq!(current.read(|value| *value).unwrap(), 42);
            assert_eq!(retained_old.read(|value| *value).unwrap(), 7);

            // The sibling still accepts its own intended load while old close waits.
            let _ = store
                .send(KeyedDocumentAction::Row(KeyedAction::new(
                    2,
                    SharedDocumentAction::reload(),
                )))
                .await
                .unwrap();
            runtime.run_until_stalled().unwrap();
            sibling_backend.complete(0, Ok(present(3, 23)));
            runtime.run_until_stalled().unwrap();
            assert_eq!(surviving.read(|value| *value).unwrap(), 23);
            assert_eq!(current.read(|value| *value).unwrap(), 42);
            if let Some(join_completion) = join_completion {
                join_completion.complete(Ok(())).unwrap();
            } else {
                old_backend.complete(0, Ok(present(99, 99)));
            }
            closing.await.unwrap();
            assert_eq!(
                store
                    .read(|state| (
                        *state.get(&1).unwrap().value(),
                        state.get(&1).unwrap().backend_revision().copied(),
                        *state.get(&2).unwrap().value(),
                        state.get(&2).unwrap().backend_revision().copied(),
                    ))
                    .await
                    .unwrap(),
                (42, Some(2), 23, Some(3))
            );
            assert_eq!(current.read(|value| *value).unwrap(), 42);
            assert_eq!(hit.read(|value| *value).unwrap(), 42);
            assert_eq!(retained_old.read(|value| *value).unwrap(), 7);
            assert_eq!(surviving.read(|value| *value).unwrap(), 23);
            assert_eq!(cancellations.load(std::sync::atomic::Ordering::SeqCst), 1);
            fresh.close().await.unwrap();
            sibling.close().await.unwrap();
            store.shutdown().await.unwrap();
        }))
        .unwrap();
        for (backend, loads) in [
            (&old_backend, 2),
            (&sibling_backend, 2),
            (&fresh_backend, 1),
        ] {
            let state = backend.state.lock().unwrap();
            assert!(state.closed);
            assert!(state.loads.is_empty());
            assert!(state.saves.is_empty());
            assert_eq!(
                (state.revisioned_load_calls, state.revisioned_save_calls),
                (loads, 0)
            );
        }
        block_on(runtime.drain_deadlines(0)).unwrap();
    }
}

/// Separates stack-child delivery from deliberate reuse of a removed stack ID.
enum StackDocumentAction {
    /// Routes an action to its original stack child instance.
    Path(StackAction<u32, SharedDocumentAction<u32, u64>>),
    /// Replaces the suffix starting at this public ID with one fresh child.
    Recreate(StackId),
}

/// Recreates a stack tail while preserving the original prefix instances.
struct StackDocumentParent {
    /// One explicit replacement state, not a value produced by the stack factory.
    replacement: Option<SharedDocumentState<u32, u64>>,
}

impl Reducer for StackDocumentParent {
    type State = StackState<SharedDocumentState<u32, u64>>;
    type Action = StackDocumentAction;
    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        _: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        if let StackDocumentAction::Recreate(id) = action {
            state.try_pop_from(id).unwrap();
            state
                .try_push(
                    id.clone(),
                    self.replacement.take().expect("one explicit replacement"),
                )
                .unwrap_or_else(|_| panic!("old stack ID was removed"));
        }
        Effect::none()
    }
}

/// Selects the complete stack so composition retains its per-instance lifetimes.
fn stack_document_state() -> TestStatePath<DocumentStack, DocumentStack> {
    StatePath::new(
        |state: &StackState<SharedDocumentState<u32, u64>>| state,
        |state| state,
    )
}

/// Routes stack actions without forwarding parent-only recreation commands.
fn stack_document_action()
-> TestActionPath<StackDocumentAction, StackAction<u32, SharedDocumentAction<u32, u64>>> {
    ActionPath::new(
        |action: &StackDocumentAction| match action {
            StackDocumentAction::Path(action) => Some(action),
            StackDocumentAction::Recreate(_) => None,
        },
        StackDocumentAction::Path,
    )
}

// Catches public stack-ID reuse renewing an old key or suffix retirement killing prefix work.
#[test]
fn stack_document_recreation_rejects_old_key_and_keeps_prefix_load() {
    let runtime = DeterministicRuntime::new();
    let backend = Memory::new();
    let (prefix_state, reducer) = SharedDocument::revisioned(20, backend.clone(), Binary);
    let session = reducer.session();
    let mut state = StackState::new();
    let prefix_id = state.push(prefix_state);
    let tail_id = state.push(reducer.state(7));
    let replacement = reducer.state(40);
    let reducer = stack(
        StackDocumentParent {
            replacement: Some(replacement),
        },
        stack_document_state(),
        stack_document_action(),
        |value: &u32, _: &mut ReduceContext<'_>| {
            panic!("this fixture recreates explicitly, not from a push seed: {value}")
        },
        reducer,
    );
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let old = SharedDocumentOwner::new(
            store
                .scope_stack(
                    stack_document_state(),
                    stack_document_action(),
                    tail_id.clone(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            session.clone(),
        );
        let prefix = SharedDocumentOwner::new(
            store
                .scope_stack(
                    stack_document_state(),
                    stack_document_action(),
                    prefix_id.clone(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            session.clone(),
        );
        let old_key = old.key(SharedKeyIdentity::new::<Binary>("tail", "binary"));
        let prefix_key = prefix.key(SharedKeyIdentity::new::<Binary>("prefix", "binary"));
        let mut old_load = Box::pin(old_key.load(SharedLoadContext::UserInitiated));
        let mut prefix_load = Box::pin(prefix_key.load(SharedLoadContext::UserInitiated));
        assert!(
            old_load
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert!(
            prefix_load
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        let _ = store
            .send(StackDocumentAction::Recreate(tail_id.clone()))
            .await
            .unwrap();
        runtime.run_until_stalled().unwrap();
        backend.complete(0, Ok(present(3, 99)));
        backend.complete(0, Ok(present(4, 23)));
        runtime.run_until_stalled().unwrap();
        assert!(old_load.await.unwrap_err().is_ended());
        assert_eq!(prefix_load.await.unwrap(), Some(23));
        assert_eq!(
            store
                .read(move |state| (
                    *state.get(&tail_id).unwrap().value(),
                    *state.get(&prefix_id).unwrap().value()
                ))
                .await
                .unwrap(),
            (40, 23)
        );
        assert!(
            old_key
                .load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_ended()
        );
        prefix.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

/// Loads a fresh cache binding and returns a reader that outlives the local cache.
///
/// The caller supplies literal load evidence; this does not write backend bytes.
async fn cached_value(
    runtime: &DeterministicRuntime,
    backend: &Memory,
    owner: &SharedDocumentOwner<u32, u64>,
    name: &'static str,
    value: u32,
) -> rca_core::SharedReader<u32> {
    let key = owner.key(SharedKeyIdentity::new::<Binary>(name, "binary"));
    let cache = SharedKeyCache::new();
    let mut loading = Box::pin(cache.shared(key, || 0));
    assert!(
        loading
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    runtime.run_until_stalled().unwrap();
    backend.complete(0, Ok(present(1, value)));
    runtime.run_until_stalled().unwrap();
    let shared = loading.await.unwrap();
    runtime.run_until_stalled().unwrap();
    shared.reader().unwrap()
}

/// Proves a replacement owner can both load and save while its reader stays attached.
async fn fresh_load_and_save(
    runtime: &DeterministicRuntime,
    backend: &Memory,
    owner: &SharedDocumentOwner<u32, u64>,
    name: &'static str,
) -> rca_core::SharedReader<u32> {
    let reader = cached_value(runtime, backend, owner, name, 41).await;
    assert_eq!(reader.read(|value| *value).unwrap(), 41);
    save_owned_value(runtime, backend, owner, name, 42).await;
    assert_eq!(reader.read(|value| *value).unwrap(), 42);
    reader
}

/// Completes one controlled key save after its captured bytes have been admitted.
async fn save_owned_value(
    runtime: &DeterministicRuntime,
    backend: &Memory,
    owner: &SharedDocumentOwner<u32, u64>,
    name: &'static str,
    value: u32,
) {
    use rca_core::SharedKey;
    let key = owner.key(SharedKeyIdentity::new::<Binary>(name, "binary"));
    let mut saving = Box::pin(key.save(&value));
    assert!(
        saving
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    runtime.run_until_stalled().unwrap();
    backend.complete_save();
    saving.await.unwrap();
    runtime.run_until_stalled().unwrap();
}

#[test]
fn child_interpreter_uses_the_explicit_fresh_generations_resource_after_old_join() {
    let runtime = DeterministicRuntime::new();
    let (_, interpreter) = SharedDocument::revisioned(7, Memory::new(), Binary);
    block_on(interpreter.session().close()).unwrap();
    let backend = Memory::new();
    let (state, resource_owner) = SharedDocument::revisioned(40, backend.clone(), Binary);
    let session = resource_owner.session();
    let store = Store::new(state, interpreter, runtime.runtime());
    let owner = document_owner(&store, session);
    let key = owner.key(SharedKeyIdentity::new::<Binary>(
        "fresh-generation",
        "binary",
    ));
    block_on(runtime.run(async {
        let mut load = Box::pin(key.load(SharedLoadContext::UserInitiated));
        assert!(
            load.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        runtime.run_until_stalled().unwrap();
        assert_eq!(backend.state.lock().unwrap().loads.len(), 1);
        backend.complete(0, Ok(present(1, 41)));
        assert_eq!(load.await.unwrap(), Some(41));
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    drop(resource_owner);
}

#[test]
fn keyed_fresh_owner_and_surviving_reader_progress_with_distinct_owned_sessions() {
    let runtime = DeterministicRuntime::new();
    let old_backend = Memory::new();
    let sibling_backend = Memory::new();
    let fresh_backend = Memory::new();
    let (old_state, interpreter) = SharedDocument::revisioned(7, old_backend.clone(), Binary);
    let old_session = interpreter.session();
    let (sibling_state, sibling_resource) =
        SharedDocument::revisioned(20, sibling_backend.clone(), Binary);
    let (replacement, fresh_resource) =
        SharedDocument::revisioned(40, fresh_backend.clone(), Binary);
    let store = Store::new(
        [(1, old_state), (2, sibling_state)].into_iter().collect(),
        KeyedDocumentParent {
            replacement: Some(replacement),
        }
        .for_each(keyed_document_state(), keyed_document_action(), interpreter),
        runtime.runtime(),
    );
    block_on(runtime.run(async {
        let old = SharedDocumentOwner::new(
            store
                .scope_keyed(keyed_document_state(), keyed_document_action(), 1)
                .await
                .unwrap(),
            |value: &u32| *value,
            old_session,
        );
        let sibling = SharedDocumentOwner::new(
            store
                .scope_keyed(keyed_document_state(), keyed_document_action(), 2)
                .await
                .unwrap(),
            |value: &u32| *value,
            sibling_resource.session(),
        );
        let original = cached_value(&runtime, &old_backend, &old, "keyed-old-reader", 7).await;
        let surviving = cached_value(
            &runtime,
            &sibling_backend,
            &sibling,
            "keyed-sibling-reader",
            20,
        )
        .await;
        let retired = old.key(SharedKeyIdentity::new::<Binary>("keyed-retired", "binary"));
        let _ = store.send(KeyedDocumentAction::Recreate(1)).await.unwrap();
        old.close().await.unwrap();
        let fresh = SharedDocumentOwner::new(
            store
                .scope_keyed(keyed_document_state(), keyed_document_action(), 1)
                .await
                .unwrap(),
            |value: &u32| *value,
            fresh_resource.session(),
        );
        let current =
            fresh_load_and_save(&runtime, &fresh_backend, &fresh, "keyed-fresh-reader").await;
        save_owned_value(
            &runtime,
            &sibling_backend,
            &sibling,
            "keyed-sibling-save",
            23,
        )
        .await;
        assert_eq!(original.read(|value| *value).unwrap(), 7);
        assert_eq!(surviving.read(|value| *value).unwrap(), 23);
        assert_eq!(current.read(|value| *value).unwrap(), 42);
        assert!(
            retired
                .load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_session()
        );
        fresh.close().await.unwrap();
        sibling.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

#[test]
fn stack_fresh_owner_and_original_prefix_reader_progress_after_retired_tail_join() {
    let runtime = DeterministicRuntime::new();
    let old_backend = Memory::new();
    let prefix_backend = Memory::new();
    let fresh_backend = Memory::new();
    let (prefix_state, interpreter) =
        SharedDocument::revisioned(20, prefix_backend.clone(), Binary);
    let prefix_session = interpreter.session();
    let (old_state, old_resource) = SharedDocument::revisioned(7, old_backend.clone(), Binary);
    let (replacement, fresh_resource) =
        SharedDocument::revisioned(40, fresh_backend.clone(), Binary);
    let mut state = StackState::new();
    let prefix_id = state.push(prefix_state);
    let tail_id = state.push(old_state);
    let reducer = stack(
        StackDocumentParent {
            replacement: Some(replacement),
        },
        stack_document_state(),
        stack_document_action(),
        |_: &u32, _: &mut ReduceContext<'_>| panic!("explicit fixture replacement"),
        interpreter,
    );
    let store = Store::new(state, reducer, runtime.runtime());
    block_on(runtime.run(async {
        let old = SharedDocumentOwner::new(
            store
                .scope_stack(
                    stack_document_state(),
                    stack_document_action(),
                    tail_id.clone(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            old_resource.session(),
        );
        let prefix = SharedDocumentOwner::new(
            store
                .scope_stack(
                    stack_document_state(),
                    stack_document_action(),
                    prefix_id.clone(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            prefix_session,
        );
        let original = cached_value(&runtime, &old_backend, &old, "stack-old-reader", 7).await;
        let surviving = cached_value(
            &runtime,
            &prefix_backend,
            &prefix,
            "stack-prefix-reader",
            20,
        )
        .await;
        let retired = old.key(SharedKeyIdentity::new::<Binary>("stack-retired", "binary"));
        let _ = store
            .send(StackDocumentAction::Recreate(tail_id.clone()))
            .await
            .unwrap();
        old.close().await.unwrap();
        let fresh = SharedDocumentOwner::new(
            store
                .scope_stack(
                    stack_document_state(),
                    stack_document_action(),
                    tail_id.clone(),
                )
                .await
                .unwrap(),
            |value: &u32| *value,
            fresh_resource.session(),
        );
        let current =
            fresh_load_and_save(&runtime, &fresh_backend, &fresh, "stack-fresh-reader").await;
        save_owned_value(&runtime, &prefix_backend, &prefix, "stack-prefix-save", 23).await;
        assert_eq!(original.read(|value| *value).unwrap(), 7);
        assert_eq!(surviving.read(|value| *value).unwrap(), 23);
        assert_eq!(current.read(|value| *value).unwrap(), 42);
        assert!(
            retired
                .load(SharedLoadContext::UserInitiated)
                .await
                .unwrap_err()
                .is_session()
        );
        fresh.close().await.unwrap();
        prefix.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}
