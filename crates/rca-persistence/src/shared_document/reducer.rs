//! Interprets document actions, validating ownership before publishing values or resolving receipts.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use rca_core::{Effect, ReduceContext, Reducer};

use super::{
    Capture, ConflictDetected, Decode, DocumentKeyError, KeyErrorKind, LoadReply, LoadToken,
    Loaded, PendingLoad, PendingProducer, PendingRegistration, PreparedLoad, ProducerTerminal,
    ReferenceSubscription, Registration, Replacement, Saved, SessionInner, SharedConflict,
    SharedDocument, SharedDocumentAction, SharedDocumentState, SharedKind, SubscriptionPhase,
};
use crate::document_transitions::{Request, Transitions};
use crate::receipt::{Reply, Resolution, deliver};
use crate::{Attempt, BackendSnapshot, Failure, Operation};

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static>
    SharedDocument<Value, Revision>
{
    /// Requires the original live session, not merely a route with the same value type.
    pub(super) fn validate_session(
        state: &SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
    ) -> Result<Arc<SessionInner>, DocumentKeyError> {
        let session = session
            .upgrade()
            .ok_or_else(|| DocumentKeyError::new(KeyErrorKind::Closed))?;
        if !Weak::ptr_eq(&state.session, &Arc::downgrade(&session)) {
            return Err(DocumentKeyError::new(KeyErrorKind::WrongSession));
        }
        if !session.open.load(Ordering::Acquire) {
            return Err(DocumentKeyError::new(KeyErrorKind::Closed));
        }
        Ok(session)
    }

    /// Delivers one key response as an effect after the actor's state commit.
    pub(super) fn respond(
        reply: LoadReply<Value>,
        result: Result<Option<Value>, DocumentKeyError>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        Effect::run(move |_| async move {
            match reply.try_send(result) {
                Ok(()) | Err(async_channel::TrySendError::Closed(_)) => {}
                Err(async_channel::TrySendError::Full(_)) => panic!("document load resolved twice"),
            }
        })
    }

    /// Publishes a present value and removes ended or rejected cache registrations.
    fn publish(
        value: &Value,
        present: bool,
        session: &Weak<SessionInner>,
        subscribers: &mut Vec<ReferenceSubscription<Value>>,
    ) {
        subscribers.retain(|subscription| {
            let Some(registration) = subscription.registration.upgrade() else {
                return false;
            };
            if !registration.active.load(Ordering::Acquire) {
                return false;
            }
            let result = if present {
                let value = (subscription.capture)(value);
                if !registration.active.load(Ordering::Acquire) {
                    return false;
                }
                registration.publish(
                    &session.upgrade().expect("live session"),
                    &subscription.subscriber,
                    value,
                )
            } else {
                Ok(true)
            };
            match result {
                Ok(true) => registration.update(SubscriptionPhase::Active { present }),
                Ok(false) => registration.fail(DocumentKeyError::new(KeyErrorKind::Ended)),
                Err(error) => {
                    registration.fail(DocumentKeyError::caused(KeyErrorKind::Access, error));
                }
            }
            registration.active.load(Ordering::Acquire)
        });
    }

    /// Commits a local edit, updates cache references and captures its save barrier.
    fn set_and_flush(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        value: &Value,
        reply: &Reply,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let Some(expected) = state.backend_revision.as_ref() else {
            return Self::resolve(
                state,
                Transitions::unavailable_barrier(&state.document, reply),
            );
        };
        let before = state.document.revision();
        let mut requests = self.transitions.set(&mut state.document, value);
        requests.extend(self.transitions.barrier(&mut state.document, false, reply));
        if state.document.revision() != before {
            state.present = true;
            Self::publish(
                state.document.value(),
                state.present,
                &state.session,
                &mut state.subscribers,
            );
        }
        self.interpret(state, requests, expected)
    }

    /// Resolves barriers without attaching terminal acknowledgements to aborted save lifetimes.
    fn resolve(
        state: &SharedDocumentState<Value, Revision>,
        resolutions: Vec<Resolution>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let acknowledgement = deliver(resolutions);
        if state.document.is_aborted() {
            acknowledgement.without_inherited_cancellation()
        } else {
            acknowledgement
        }
    }

    /// Captures a loaded state's barrier before interpreting any resulting save.
    fn flush(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        closing: bool,
        reply: &Reply,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let Some(expected) = state.backend_revision.as_ref() else {
            return Self::resolve(
                state,
                Transitions::unavailable_barrier(&state.document, reply),
            );
        };
        let requests = self
            .transitions
            .barrier(&mut state.document, closing, reply);
        self.interpret(state, requests, expected)
    }

    /// Converts shared transition requests into resource-bound effects and receipt delivery.
    fn interpret(
        &self,
        state: &SharedDocumentState<Value, Revision>,
        requests: Vec<Request<Value>>,
        expected: &Revision,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        Effect::merge(requests.into_iter().map(|request| match request {
            Request::Save {
                attempt,
                revision,
                value,
            } => {
                let binding = state
                    .binding
                    .upgrade()
                    .expect("live session retains resource binding");
                let saving = (binding.save)(value, expected.clone(), revision);
                let session = state
                    .session
                    .upgrade()
                    .expect("admitted reduction retains session");
                Effect::future(async move {
                    Some(SharedDocumentAction(SharedKind::Saved {
                        _session: session,
                        attempt,
                        revision,
                        result: saving.await,
                    }))
                })
                .cancellable(self.transitions.save_id.clone())
            }
            Request::Resolve(resolutions) => Self::resolve(state, resolutions),
        }))
    }

    /// Starts the latest reload and resolves any superseded caller before its new completion.
    pub(super) fn reload(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Arc<SessionInner>,
        reply: Option<PendingLoad<Value>>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if state.document.closing || state.document.aborted || !session.open.load(Ordering::Acquire)
        {
            return reply.map_or_else(Effect::none, |reply| {
                Self::respond(
                    reply.reply,
                    Err(DocumentKeyError::new(KeyErrorKind::Closed)),
                )
            });
        }
        let previous = std::mem::replace(&mut state.reply, reply);
        let attempt = self.transitions.attempt();
        state.loading = Some(attempt);
        state.load_started_after = state.last_save;
        state.deferred = None;
        state.load_error = None;
        let binding = state
            .binding
            .upgrade()
            .expect("live session retains resource binding");
        let loading = (binding.load)();
        let session = Arc::clone(session);
        let loading = Effect::future(async move {
            Some(SharedDocumentAction(SharedKind::Loaded {
                _session: session,
                attempt,
                result: loading.await,
            }))
        })
        .cancellable_in_flight(self.transitions.load_id.clone());
        let previous = previous.map_or_else(Effect::none, |previous| {
            previous.token.cancel();
            Self::respond(
                previous.reply,
                Err(DocumentKeyError::new(KeyErrorKind::Superseded)),
            )
        });
        Effect::merge([previous, loading])
    }
}

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static>
    SharedDocument<Value, Revision>
{
    /// Admits a live key load without allowing its cancelled future to commit later.
    fn key_load(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        token: &Arc<LoadToken>,
        reply: &LoadReply<Value>,
        capture: &Arc<Capture<Value>>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let current = match Self::validate_session(state, session) {
            Ok(session) => session,
            Err(error) => return Self::respond(reply.clone(), Err(error)),
        };
        if !token.is_active() {
            return Self::respond(
                reply.clone(),
                Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
            );
        }
        self.reload(
            state,
            &current,
            Some(PendingLoad {
                token: Arc::clone(token),
                reply: reply.clone(),
                capture: Arc::clone(capture),
                authority: None,
            }),
        )
    }

    /// Cancels only the pending load whose session and token match this action.
    fn key_cancel(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        token: &Arc<LoadToken>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if Self::validate_session(state, session).is_err()
            || !state
                .reply
                .as_ref()
                .is_some_and(|pending| Arc::ptr_eq(&pending.token, token))
        {
            return Effect::none();
        }
        state.loading = None;
        let reply = state.reply.take().expect("matched pending load");
        Effect::merge([
            Self::respond(
                reply.reply,
                Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
            ),
            Effect::cancel(self.transitions.load_id.clone()),
        ])
    }

    /// Validates producer admission and transfers its one delivery effect into the actor.
    fn observe(
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        pending: &PendingProducer<Value, Revision>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if let Err(error) = Self::validate_session(state, session) {
            pending.registration.fail(error);
            return Effect::none();
        }
        if state.document.aborted || !pending.registration.active.load(Ordering::Acquire) {
            pending.registration.cancel();
            return Effect::none();
        }
        pending.registration.update(SubscriptionPhase::Active {
            present: state.present,
        });
        state.producers.push(Arc::downgrade(&pending.registration));
        pending
            .effect
            .lock()
            .expect("document producer handoff poisoned")
            .take()
            .map_or_else(Effect::none, |effect| *effect)
    }

    /// Accepts a producer snapshot or revalidates it after an intervening local save.
    fn external_load(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        registration: &Weak<Registration>,
        reply: &LoadReply<Value>,
        capture: &Arc<Capture<Value>>,
        snapshot: Option<&(u64, BackendSnapshot<Option<Revision>>)>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let current = match Self::validate_session(state, session) {
            Ok(session) => session,
            Err(error) => return Self::respond(reply.clone(), Err(error)),
        };
        if state.document.aborted
            || !registration
                .upgrade()
                .is_some_and(|registration| registration.active.load(Ordering::Acquire))
        {
            return Self::respond(
                reply.clone(),
                Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
            );
        }
        let pending = PendingLoad {
            token: Arc::new(LoadToken::new()),
            reply: reply.clone(),
            capture: Arc::clone(capture),
            authority: Some(Weak::clone(registration)),
        };
        if let Some((captured_after, snapshot)) = snapshot {
            let binding = state
                .binding
                .upgrade()
                .expect("live session retains resource binding");
            match (&binding.decode, &snapshot.revision) {
                (Decode::Plain(decode), _) => {
                    self.external_snapshot(state, &current, pending, *captured_after, || {
                        decode(snapshot.bytes.clone())
                    })
                }
                (Decode::Revisioned(decode), Some(revision)) => {
                    self.external_snapshot(state, &current, pending, *captured_after, || {
                        decode(BackendSnapshot {
                            revision: revision.clone(),
                            bytes: snapshot.bytes.clone(),
                        })
                    })
                }
                (Decode::Revisioned(_), None) => Self::respond(
                    reply.clone(),
                    Err(DocumentKeyError::new(KeyErrorKind::Load)),
                ),
            }
        } else {
            self.reload(state, &current, Some(pending))
        }
    }

    /// Revalidates stale captures before decoding a correctly typed producer snapshot.
    fn external_snapshot(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Arc<SessionInner>,
        pending: PendingLoad<Value>,
        captured_after: u64,
        decode: impl FnOnce() -> Loaded<Value, Revision>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if session.saved_epoch.load(Ordering::Acquire) != captured_after {
            return self.reload(state, session, Some(pending));
        }
        let previous = state.reply.replace(pending);
        let attempt = self.transitions.attempt();
        state.loading = Some(attempt);
        state.load_started_after = state.last_save;
        state.deferred = None;
        let loaded = decode();
        let previous = previous.map_or_else(Effect::none, |previous| {
            Self::respond(
                previous.reply,
                Err(DocumentKeyError::new(KeyErrorKind::Superseded)),
            )
        });
        let applied = Self::loaded(state, session, attempt, &Ok(loaded));
        Effect::merge([previous, applied])
    }

    /// Preserves the producer's first terminal result after exact-session validation.
    fn producer_terminal(
        state: &SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        terminal: &ProducerTerminal,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if let Err(error) = Self::validate_session(state, session) {
            terminal.registration.fail(error);
        } else if terminal.registration.active.load(Ordering::Acquire) {
            match &terminal.outcome {
                Ok(()) => terminal.registration.finish(),
                Err(error) if error.is_cancelled() => terminal.registration.cancel(),
                Err(error) => terminal.registration.fail(error.clone()),
            }
        }
        Effect::none()
    }

    /// Captures the value at registration commit, not at the preceding key load.
    fn subscribe(
        state: &mut SharedDocumentState<Value, Revision>,
        session: &Weak<SessionInner>,
        pending: &PendingRegistration<Value>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if let Err(error) = Self::validate_session(state, session) {
            pending.registration.fail(error);
            return Effect::none();
        }
        if !pending.registration.active.load(Ordering::Acquire) {
            return Effect::none();
        }
        if state.document.aborted {
            pending
                .registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended));
            return Effect::none();
        }
        let captured = state
            .present
            .then(|| (pending.capture)(state.document.value()));
        if !pending.registration.active.load(Ordering::Acquire) {
            return Effect::none();
        }
        let result = captured.map_or(Ok(true), |value| {
            pending.registration.publish(
                &state.session.upgrade().expect("live session"),
                &pending.subscriber,
                value,
            )
        });
        match result {
            Ok(true) => {
                pending.registration.update(SubscriptionPhase::Active {
                    present: state.present,
                });
                state.subscribers.push(ReferenceSubscription {
                    registration: Arc::downgrade(&pending.registration),
                    subscriber: pending.subscriber.clone(),
                    capture: Arc::clone(&pending.capture),
                });
            }
            Ok(false) => pending
                .registration
                .fail(DocumentKeyError::new(KeyErrorKind::Ended)),
            Err(error) => pending
                .registration
                .fail(DocumentKeyError::caused(KeyErrorKind::Access, error)),
        }
        Effect::none()
    }

    /// Revokes delivery and resolves outstanding barriers without claiming a physical join.
    fn abort(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        state.loading = None;
        let reply = state.reply.take().map_or_else(Effect::none, |reply| {
            Self::respond(
                reply.reply,
                Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
            )
        });
        for subscription in state.subscribers.drain(..) {
            if let Some(registration) = subscription.registration.upgrade() {
                registration.cancel();
            }
        }
        for producer in state.producers.drain(..) {
            if let Some(producer) = producer.upgrade() {
                producer.cancel();
            }
        }
        let resolutions = Transitions::abort(&mut state.document);
        Effect::merge([
            reply,
            Effect::merge([
                Effect::cancel(self.transitions.load_id.clone()),
                Effect::cancel(self.transitions.save_id.clone()),
                deliver(resolutions).without_inherited_cancellation(),
            ]),
        ])
    }

    /// Applies an independent reload using its original save-order observation.
    fn loaded(
        state: &mut SharedDocumentState<Value, Revision>,
        session: &SessionInner,
        attempt: Attempt,
        result: &Result<Loaded<Value, Revision>, Failure>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        Self::loaded_correlated(state, session, attempt, result, false)
    }

    /// Prepares clones and comparisons before checking the final cancellation fences.
    fn prepare_load(
        state: &SharedDocumentState<Value, Revision>,
        attempt: Attempt,
        result: &Result<Loaded<Value, Revision>, Failure>,
        correlated: bool,
    ) -> PreparedLoad<Value, Revision> {
        let superseded = !correlated && state.load_started_after != state.last_save;
        let has_pending = Transitions::has_pending(&state.document) || correlated;
        // Every user Clone/Eq/capture and allocation precedes the final fence.
        let deferred = if !superseded && !correlated {
            result.as_ref().ok().and_then(|loaded| {
                state
                    .document
                    .saving_revision()
                    .filter(|_| {
                        state.revisioned
                            && Some(&loaded.revision) != state.backend_revision.as_ref()
                    })
                    .map(|_| (attempt, loaded.clone()))
            })
        } else {
            None
        };
        let external = result.as_ref().ok().filter(|loaded| {
            state.revisioned && Some(&loaded.revision) != state.backend_revision.as_ref()
        });
        let conflicted = !superseded && has_pending && external.is_some();
        let conflict = if deferred.is_some() || conflicted {
            external.map_or(Replacement::Keep, |loaded| {
                Replacement::Replace(Some(SharedConflict {
                    revision: loaded.revision.clone(),
                    bytes: loaded.bytes.clone(),
                    decoded: loaded.decoded.clone(),
                }))
            })
        } else if correlated
            || (!has_pending && result.as_ref().is_ok_and(|loaded| loaded.decoded.is_ok()))
        {
            Replacement::Replace(None)
        } else {
            Replacement::Keep
        };
        let error = match result {
            Err(failure) => Some(failure.clone()),
            Ok(loaded) => loaded.decoded.as_ref().err().cloned(),
        };
        let accepted = if !has_pending && !superseded {
            result
                .as_ref()
                .ok()
                .and_then(|loaded| loaded.decoded.as_ref().ok())
                .cloned()
                .map_or(Replacement::Keep, Replacement::Replace)
        } else {
            Replacement::Keep
        };
        let mut backend_revision = None;
        if let Ok(loaded) = result {
            Self::clone_revision(&mut backend_revision, &loaded.revision);
        }
        PreparedLoad {
            superseded,
            has_pending,
            conflicted,
            deferred,
            conflict,
            error,
            accepted,
            backend_revision,
        }
    }

    /// Preserves a revision type's allocation-reusing clone when replacing an existing identity.
    fn clone_revision(target: &mut Option<Revision>, revision: &Revision) {
        match target {
            Some(target) => target.clone_from(revision),
            None => *target = Some(revision.clone()),
        }
    }

    /// Commits prepared load state only while its session, registration and token permit it.
    ///
    /// Correlated snapshots resolve after the particular save that deferred them.
    fn loaded_correlated(
        state: &mut SharedDocumentState<Value, Revision>,
        session: &SessionInner,
        attempt: Attempt,
        result: &Result<Loaded<Value, Revision>, Failure>,
        correlated: bool,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if state.loading != Some(attempt) {
            return Effect::none();
        }
        let PreparedLoad {
            superseded,
            has_pending,
            conflicted,
            mut deferred,
            mut conflict,
            mut error,
            mut accepted,
            mut backend_revision,
        } = Self::prepare_load(state, attempt, result, correlated);
        let token = state
            .reply
            .as_ref()
            .map(|pending| Arc::clone(&pending.token));
        let requires_authority = state
            .reply
            .as_ref()
            .is_some_and(|pending| pending.authority.is_some());
        let authority = state
            .reply
            .as_ref()
            .and_then(|pending| pending.authority.as_ref())
            .and_then(Weak::upgrade);

        // Lock order is session -> registration -> per-load token. Cancellation
        // takes only its own fence; callbacks/destructors never run under these.
        let session_guard = session
            .commit
            .lock()
            .expect("document session commit poisoned");
        let registration_guard = authority.as_ref().map(|registration| {
            registration
                .commit
                .lock()
                .expect("document commit poisoned")
        });
        let token_guard = token
            .as_ref()
            .map(|token| token.commit.lock().expect("document load token poisoned"));
        let authorised = session.open.load(Ordering::Acquire)
            && token.as_ref().is_none_or(|token| token.is_active())
            && (!requires_authority
                || authority
                    .as_ref()
                    .is_some_and(|registration| registration.active.load(Ordering::Acquire)));
        let waiting = authorised && deferred.is_some();
        if authorised && !superseded {
            if let Replacement::Replace(conflict) = &mut conflict {
                std::mem::swap(&mut state.conflict, conflict);
            }
            if waiting {
                std::mem::swap(&mut state.deferred, &mut deferred);
            } else {
                std::mem::swap(&mut state.load_error, &mut error);
                if let Replacement::Replace(value) = &mut accepted {
                    state.present = value.is_some();
                    Transitions::accept_external(&mut state.document, value);
                    std::mem::swap(&mut state.backend_revision, &mut backend_revision);
                }
            }
        }
        if !waiting {
            state.loading = None;
        }
        drop(token_guard);
        drop(registration_guard);
        drop(session_guard);
        // All displaced values, causes and deferred snapshots are still owned
        // by locals here and therefore drop only after the commit fences.
        if waiting {
            return Effect::none();
        }
        let pending = state.reply.take();
        if !authorised {
            return pending.map_or_else(Effect::none, |pending| {
                Self::respond(
                    pending.reply,
                    Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
                )
            });
        }
        if matches!(accepted, Replacement::Replace(_)) {
            Self::publish(
                state.document.value(),
                state.present,
                &state.session,
                &mut state.subscribers,
            );
        }
        pending.map_or_else(Effect::none, |pending| {
            Self::respond_loaded(state, pending, result, superseded, has_pending, conflicted)
        })
    }

    /// Reports the accepted local or external value without hiding conflicts or decode failures.
    fn respond_loaded(
        state: &SharedDocumentState<Value, Revision>,
        pending: PendingLoad<Value>,
        result: &Result<Loaded<Value, Revision>, Failure>,
        superseded: bool,
        has_pending: bool,
        conflicted: bool,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        let result = if superseded {
            Ok(Some((pending.capture)(state.document.value())))
        } else {
            match result {
                Err(failure) => Err(DocumentKeyError::caused(
                    KeyErrorKind::Load,
                    failure.clone(),
                )),
                Ok(_) if conflicted => Err(DocumentKeyError::new(KeyErrorKind::Conflict)),
                Ok(loaded) => match &loaded.decoded {
                    Err(failure) => Err(DocumentKeyError::caused(
                        KeyErrorKind::Load,
                        failure.clone(),
                    )),
                    Ok(_) if has_pending => Ok(Some((pending.capture)(state.document.value()))),
                    Ok(value) => Ok(value.as_ref().map(|value| (pending.capture)(value))),
                },
            }
        };
        Self::respond(pending.reply, result)
    }

    /// Resolves actionable requests when their state's physical session has ended.
    fn reject_closed(
        action: &SharedDocumentAction<Value, Revision>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        match &action.0 {
            SharedKind::SetAndFlush { reply, .. }
            | SharedKind::Flush { reply, .. }
            | SharedKind::KeySave { reply, .. } => {
                deliver(vec![(reply.clone(), Err(crate::ReceiptError::Aborted))])
            }
            SharedKind::KeyLoad { reply, .. } | SharedKind::ExternalLoad { reply, .. } => {
                Self::respond(
                    reply.clone(),
                    Err(DocumentKeyError::new(KeyErrorKind::Closed)),
                )
            }
            SharedKind::Subscribe { pending, .. } => {
                pending
                    .registration
                    .fail(DocumentKeyError::new(KeyErrorKind::Closed));
                Effect::none()
            }
            SharedKind::Observe { pending, .. } => {
                pending
                    .registration
                    .fail(DocumentKeyError::new(KeyErrorKind::Closed));
                Effect::none()
            }
            SharedKind::ProducerTerminal { terminal, .. } => {
                terminal.registration.cancel();
                Effect::none()
            }
            _ => Effect::none(),
        }
    }

    /// Acknowledges the matching save before releasing its deferred external snapshot.
    fn saved(
        &mut self,
        state: &mut SharedDocumentState<Value, Revision>,
        session: &SessionInner,
        attempt: Attempt,
        revision: u64,
        result: &Result<Saved<Value, Revision>, Failure>,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        if !Transitions::is_saving(&state.document, attempt, revision) {
            return Effect::none();
        }
        let outcome = match result {
            Ok(Saved::Committed(backend_revision)) => {
                session
                    .saved_epoch
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                        epoch.checked_add(1)
                    })
                    .expect("document save epoch exhausted");
                Self::clone_revision(&mut state.backend_revision, backend_revision);
                state.last_save = Some(attempt);
                state.present = true;
                Ok(backend_revision)
            }
            Ok(Saved::Conflict(conflict)) => {
                state.conflict = Some(conflict.clone());
                Err(Failure::new(
                    Operation::Save,
                    Some(revision),
                    ConflictDetected,
                ))
            }
            Err(failure) => Err(failure.clone()),
        };
        match outcome {
            Ok(expected) => {
                let requests =
                    self.transitions
                        .saved(&mut state.document, attempt, revision, &Ok(()));
                let deferred = Self::release_deferred(state, session);
                Self::publish(
                    state.document.value(),
                    state.present,
                    &state.session,
                    &mut state.subscribers,
                );
                Effect::merge([deferred, self.interpret(state, requests, expected)])
            }
            Err(failure) => {
                let resolutions = Transitions::failed_save(&mut state.document, &failure);
                let deferred = Self::release_deferred(state, session);
                Effect::merge([deferred, Self::resolve(state, resolutions)])
            }
        }
    }

    /// Releases correlated load evidence only after its save updates acknowledgement and failure state.
    fn release_deferred(
        state: &mut SharedDocumentState<Value, Revision>,
        session: &SessionInner,
    ) -> Effect<SharedDocumentAction<Value, Revision>> {
        // This admitted completion owns the save that deferred this reload.
        // Consume it before interpreting any next save produced by the transition.
        state
            .deferred
            .take()
            .map_or_else(Effect::none, |(loading, loaded)| {
                Self::loaded_correlated(state, session, loading, &Ok(loaded), true)
            })
    }
}

impl<Value: Clone + Send + 'static, Revision: Clone + Eq + Send + 'static> Reducer
    for SharedDocument<Value, Revision>
{
    type State = SharedDocumentState<Value, Revision>;
    type Action = SharedDocumentAction<Value, Revision>;

    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        _: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        if let SharedKind::OwnerClose { session } = &action.0
            && !Weak::ptr_eq(&state.session, session)
        {
            return Effect::none();
        }
        let aborting = matches!(&action.0, SharedKind::Abort | SharedKind::OwnerClose { .. });
        let Some(retained_session) = state.session.upgrade() else {
            return if aborting {
                self.abort(state)
            } else {
                Self::reject_closed(action)
            };
        };
        if !retained_session.open.load(Ordering::Acquire) && !aborting {
            return Self::reject_closed(action);
        }
        let effect = match &action.0 {
            SharedKind::Reload => self.reload(state, &retained_session, None),
            SharedKind::CancelLoad => {
                state.loading = None;
                let reply = state.reply.take().map_or_else(Effect::none, |reply| {
                    Self::respond(
                        reply.reply,
                        Err(DocumentKeyError::new(KeyErrorKind::Cancelled)),
                    )
                });
                Effect::merge([reply, Effect::cancel(self.transitions.load_id.clone())])
            }
            SharedKind::KeyLoad {
                session,
                token,
                reply,
                capture,
            } => self.key_load(state, session, token, reply, capture),
            SharedKind::KeyCancel { session, token } => self.key_cancel(state, session, token),
            SharedKind::KeySave {
                session,
                value,
                reply,
            } => {
                if Self::validate_session(state, session).is_err() {
                    return deliver(vec![(reply.clone(), Err(crate::ReceiptError::Aborted))]);
                }
                self.set_and_flush(state, value, reply)
            }
            SharedKind::Observe { session, pending } => Self::observe(state, session, pending),
            SharedKind::ExternalLoad {
                session,
                registration,
                reply,
                capture,
                snapshot,
            } => self.external_load(
                state,
                session,
                registration,
                reply,
                capture,
                snapshot.as_ref(),
            ),
            SharedKind::ProducerTerminal { session, terminal } => {
                Self::producer_terminal(state, session, terminal)
            }
            SharedKind::Subscribe { session, pending } => Self::subscribe(state, session, pending),
            SharedKind::SetAndFlush { value, reply } => self.set_and_flush(state, value, reply),
            SharedKind::Flush { closing, reply } => self.flush(state, *closing, reply),
            SharedKind::Abort | SharedKind::OwnerClose { .. } => self.abort(state),
            SharedKind::Loaded {
                attempt, result, ..
            } => Self::loaded(state, &retained_session, *attempt, result),
            SharedKind::Saved {
                attempt,
                revision,
                result,
                ..
            } => self.saved(state, &retained_session, *attempt, *revision, result),
        };
        // Keep the actual state-bound resource alive through user callbacks and
        // effect construction. Final owners/destructors drop outside all fences.
        drop(retained_session);
        effect
    }
}
