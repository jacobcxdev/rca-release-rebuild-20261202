//! Exercises private publication, cancellation, and session ownership boundaries.

use std::future::{poll_fn, ready};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use rca_core::{Reduce, Store};
use rca_test::DeterministicRuntime;

use super::{DocumentKeyError, KeyErrorKind, SharedDocument, SharedDocumentSession};
use crate::{Backend, BackendSession};

/// Measures actual close ownership and error storage in the existing isolated process.
#[cfg(feature = "file")]
pub(crate) fn measure_session_allocations() {
    for producer_count in [0, 1, 16, 256] {
        let before = dhat::HeapStats::get();
        let backend = Arc::new(ControlledClose {
            ready: AtomicBool::new(true),
            ..ControlledClose::default()
        });
        let session = SharedDocumentSession::new(Arc::clone(&backend), None);
        for _ in 0..producer_count {
            let registration = super::Registration::new();
            session
                .admit()
                .unwrap()
                .attach(&registration, Box::pin(ready(Ok(()))));
        }
        let admitted = dhat::HeapStats::get();
        let future_size = {
            let mut close = std::pin::pin!(session.close());
            let size = std::mem::size_of_val(close.as_ref().get_ref());
            assert!(matches!(
                close.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(()))
            ));
            size
        };
        let closed = dhat::HeapStats::get();
        let retained_debt_capacity = session.inner.control.lock().unwrap().debts.capacity();
        assert_eq!(retained_debt_capacity, 0);
        drop(session);
        drop(backend);
        let released = dhat::HeapStats::get();
        assert_eq!(released.curr_blocks, before.curr_blocks);
        assert_eq!(released.curr_bytes, before.curr_bytes);
        println!(
            "shared document joins={producer_count} close_future_size={future_size} admitted_bytes={} closed_bytes={} close_allocations={} retained_debt_capacity={retained_debt_capacity}",
            admitted.curr_bytes - before.curr_bytes,
            closed.curr_bytes - before.curr_bytes,
            closed.total_blocks - admitted.total_blocks,
        );
    }

    for caused in [false, true] {
        let before = dhat::HeapStats::get();
        let error = if caused {
            DocumentKeyError::caused(KeyErrorKind::Load, std::fmt::Error)
        } else {
            DocumentKeyError::new(KeyErrorKind::Cancelled)
        };
        let created = dhat::HeapStats::get();
        let clone = error.clone();
        let cloned = dhat::HeapStats::get();
        assert_eq!(cloned.total_blocks, created.total_blocks);
        drop((error, clone));
        let released = dhat::HeapStats::get();
        assert_eq!(released.curr_blocks, before.curr_blocks);
        assert_eq!(released.curr_bytes, before.curr_bytes);
        println!(
            "document key error caused={caused} size={} result_size={} created_blocks={} created_bytes={} clone_blocks={}",
            std::mem::size_of::<DocumentKeyError>(),
            std::mem::size_of::<Result<Option<u32>, DocumentKeyError>>(),
            created.total_blocks - before.total_blocks,
            created.total_bytes - before.total_bytes,
            cloned.total_blocks - created.total_blocks,
        );
    }

    let before = dhat::HeapStats::get();
    let failure = super::SessionFailure::new(std::fmt::Error);
    let created = dhat::HeapStats::get();
    let clone = failure.clone();
    assert!(std::ptr::eq(failure.error(), clone.error()));
    let cloned = dhat::HeapStats::get();
    assert_eq!(cloned.total_blocks, created.total_blocks);
    drop((failure, clone));
    let released = dhat::HeapStats::get();
    assert_eq!(released.curr_blocks, before.curr_blocks);
    assert_eq!(released.curr_bytes, before.curr_bytes);
    println!(
        "session failure size={} created_blocks={} created_bytes={} clone_blocks={}",
        std::mem::size_of::<super::SessionFailure>(),
        created.total_blocks - before.total_blocks,
        created.total_bytes - before.total_bytes,
        cloned.total_blocks - created.total_blocks,
    );

    measure_key_future_sizes();
}

/// Measures public futures without admitting a load or save to the backend.
#[cfg(feature = "file")]
fn measure_key_future_sizes() {
    use rca_core::{
        ActionPath, SharedKey, SharedKeyIdentity, SharedLoadContext, SharedReaderKey, StatePath,
    };

    let runtime = DeterministicRuntime::with_step_budget(64);
    let before = dhat::HeapStats::get();
    let (state, document) = SharedDocument::new(
        vec![7],
        ControlledClose {
            ready: AtomicBool::new(true),
            ..ControlledClose::default()
        },
        Bytes,
    );
    let created = dhat::HeapStats::get();
    println!(
        "shared document constructor blocks={} bytes={} debt_size={} state_size={}",
        created.total_blocks - before.total_blocks,
        created.total_bytes - before.total_bytes,
        std::mem::size_of::<super::session::Debt>(),
        std::mem::size_of_val(&state),
    );
    let session = document.session();
    let store = Store::new(state, document, runtime.runtime());
    let owner = super::SharedDocumentOwner::new(
        store.scope(
            StatePath::new(
                |state: &super::SharedDocumentState<Vec<u8>>| state,
                |state| state,
            ),
            ActionPath::new(
                |action: &super::SharedDocumentAction<Vec<u8>>| Some(action),
                |action| action,
            ),
        ),
        Clone::clone,
        session,
    );
    let key = owner.key(SharedKeyIdentity::new::<Bytes>("future-layout", "v1"));
    let load = key.load(SharedLoadContext::UserInitiated);
    let value = Vec::new();
    let save = key.save(&value);
    let close = owner.close();
    println!(
        "document key public futures load={} save={} owner_close={} action={}",
        std::mem::size_of_val(&load),
        std::mem::size_of_val(&save),
        std::mem::size_of_val(&close),
        std::mem::size_of::<super::SharedDocumentAction<Vec<u8>>>(),
    );
    drop((load, save, close));
    futures_executor::block_on(runtime.run(async {
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
}

/// Checks redacted error traces and source identity in fresh child processes.
#[cfg(feature = "file")]
pub(crate) fn check_error_backtraces(enabled: bool) {
    use std::error::Error;

    for caused in [false, true] {
        let error = if caused {
            DocumentKeyError::caused(KeyErrorKind::Load, io::Error::other("private key cause"))
        } else {
            DocumentKeyError::new(KeyErrorKind::Cancelled)
        };
        let clone = error.clone();
        let displayed = error.to_string();
        crate::document::tests::assert_display_rejects_writes(
            &error,
            if caused {
                "document key Load failed"
            } else {
                "document key Cancelled failed"
            },
            enabled,
        );
        assert_eq!(displayed, clone.to_string());
        assert!(!displayed.contains("private key cause"));
        assert!(!format!("{error:?}").contains("private key cause"));
        assert_eq!(error.source().is_some(), caused);
        if caused {
            assert!(std::ptr::eq(error.error().unwrap(), clone.error().unwrap()));
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .to_string(),
                "private key cause"
            );
        }
        assert_eq!(displayed.lines().count() > 1, enabled);
    }

    let failure = super::SessionFailure::new(io::Error::other("private join cause"));
    let clone = failure.clone();
    let displayed = failure.to_string();
    crate::document::tests::assert_display_rejects_writes(
        &failure,
        "physical session join failed",
        enabled,
    );
    assert_eq!(displayed, clone.to_string());
    assert!(!displayed.contains("private join cause"));
    assert!(!format!("{failure:?}").contains("private join cause"));
    assert!(std::ptr::eq(failure.error(), clone.error()));
    assert_eq!(
        failure
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .to_string(),
        "private join cause"
    );
    assert_eq!(displayed.lines().count() > 1, enabled);
    let session_error = super::SessionCloseError {
        failures: vec![failure],
    };
    crate::document::tests::assert_display_rejects_writes(
        &session_error,
        "document session did not close successfully",
        true,
    );
}

// Private protocol witness using an actual public subscription; not a public race schedule.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps the real subscription, cancellation and rejected-value ownership in one trace"
)]
fn cancelled_registration_rejects_retained_publication_without_replacing_reader() {
    use futures_executor::block_on;
    use rca_core::{
        ActionPath, SharedKeyCache, SharedKeyIdentity, SharedLoadContext, SharedReaderKey,
        SharedSubscribeContext, SharedSubscriber, StatePath,
    };

    #[derive(Clone)]
    struct Value {
        number: u8,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Value {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Encoding;
    impl crate::Codec<Value> for Encoding {
        type Error = io::Error;
        fn encode(&self, value: &Value) -> Result<Vec<u8>, Self::Error> {
            Ok(vec![value.number])
        }
        fn decode(&self, bytes: &[u8]) -> Result<Value, Self::Error> {
            let [number] = bytes else {
                return Err(io::Error::other("expected one byte"));
            };
            Ok(Value {
                number: *number,
                drops: Arc::new(AtomicUsize::new(0)),
            })
        }
    }
    struct ReferenceKey(Arc<Mutex<Option<SharedSubscriber<Value>>>>);
    impl SharedReaderKey for ReferenceKey {
        type Value = Value;
        type Error = std::convert::Infallible;
        type Subscription = ();

        fn identity(&self) -> SharedKeyIdentity {
            SharedKeyIdentity::new::<Self>("cancelled-publication", "value")
        }
        fn load(
            &self,
            _: SharedLoadContext<'_, Value>,
        ) -> impl Future<Output = Result<Option<Value>, Self::Error>> + Send {
            ready(Ok(None))
        }
        fn subscribe(
            &self,
            _: SharedSubscribeContext,
            subscriber: SharedSubscriber<Value>,
        ) -> Result<(), Self::Error> {
            *self.0.lock().unwrap() = Some(subscriber);
            Ok(())
        }
    }

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let io_calls = Arc::clone(&backend.load_save_calls);
    let (state, reducer) = SharedDocument::new(
        Value {
            number: 7,
            drops: Arc::new(AtomicUsize::new(0)),
        },
        backend,
        Encoding,
    );
    let session = reducer.session();
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = super::SharedDocumentOwner::new(
        store.scope(
            StatePath::new(
                |state: &super::SharedDocumentState<Value>| state,
                |state| state,
            ),
            ActionPath::new(
                |action: &super::SharedDocumentAction<Value>| Some(action),
                |action| action,
            ),
        ),
        Clone::clone,
        session.clone(),
    );
    let key = owner.key(SharedKeyIdentity::new::<Encoding>(
        "cancelled-publication",
        "document",
    ));
    let subscriber = Arc::new(Mutex::new(None));
    let cached_drops = Arc::new(AtomicUsize::new(0));
    let rejected_drops = Arc::new(AtomicUsize::new(0));
    let cache = SharedKeyCache::new();
    let reader = block_on(
        cache.reader(ReferenceKey(Arc::clone(&subscriber)), || Value {
            number: 3,
            drops: Arc::clone(&cached_drops),
        }),
    )
    .unwrap();
    let subscriber = subscriber.lock().unwrap().take().unwrap();
    let guard = key
        .subscribe(SharedSubscribeContext::UserInitiated, subscriber.clone())
        .unwrap();
    runtime.run_until_stalled().unwrap();
    assert!(guard.status().is_active());
    assert_eq!(reader.read(|value| value.number).unwrap(), 3);
    guard.cancel();
    assert!(guard.status().is_cancelled());
    assert!(session.inner.open.load(Ordering::Acquire));
    assert!(subscriber.prepare_publication().is_some());

    // Continue the actual private publication protocol after its real guard
    // was revoked. No active flag, registration or subscriber is fabricated.
    assert!(
        !guard
            .registration
            .publish(
                &session.inner,
                &subscriber,
                Value {
                    number: 9,
                    drops: Arc::clone(&rejected_drops)
                },
            )
            .unwrap()
    );
    assert_eq!(rejected_drops.load(Ordering::SeqCst), 1);
    assert_eq!(cached_drops.load(Ordering::SeqCst), 0);
    assert_eq!(reader.read(|value| value.number).unwrap(), 3);
    assert!(guard.status().is_cancelled());
    assert!(!guard.status().is_active());
    assert!(guard.status().error().is_none());
    guard.cancel();
    runtime.run_until_stalled().unwrap();
    assert_eq!(rejected_drops.load(Ordering::SeqCst), 1);
    block_on(runtime.run(async {
        owner.close().await.unwrap();
        store.shutdown().await.unwrap();
    }))
    .unwrap();
    drop(reader);
    assert_eq!(cached_drops.load(Ordering::SeqCst), 1);
    assert_eq!(rejected_drops.load(Ordering::SeqCst), 1);
    assert_eq!(io_calls.load(Ordering::SeqCst), 0);
    assert!(guard.status().is_cancelled());
}

#[derive(Default)]
struct ControlledClose {
    ready: AtomicBool,
    polls: AtomicUsize,
    load_save_calls: Arc<AtomicUsize>,
    wake: Mutex<Option<Waker>>,
}

impl Backend for ControlledClose {
    type Error = io::Error;

    fn load(&self) -> impl Future<Output = Result<Option<Vec<u8>>, Self::Error>> + Send {
        // Unexpected load/save calls remain observable and fail.
        self.load_save_calls.fetch_add(1, Ordering::SeqCst);
        ready(Err(io::Error::other("load unsupported")))
    }

    fn save(&self, _: Vec<u8>) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.load_save_calls.fetch_add(1, Ordering::SeqCst);
        ready(Err(io::Error::other("save unsupported")))
    }
}

impl BackendSession for ControlledClose {
    fn close(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        poll_fn(|context| {
            self.polls.fetch_add(1, Ordering::SeqCst);
            *self.wake.lock().unwrap() = Some(context.waker().clone());
            if self.ready.load(Ordering::SeqCst) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
    }
}

#[derive(Default)]
struct WakeCount(AtomicUsize);

impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn orphaned_state_still_accepts_public_abort_with_a_distinct_interpreter() {
    let backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let calls = Arc::clone(&backend.load_save_calls);
    let (state, document) = SharedDocument::new(vec![7], backend, Bytes);
    let session = document.session();
    let weak = Arc::downgrade(&session.inner);
    futures_executor::block_on(session.close()).unwrap();
    drop(document);
    drop(session);
    assert!(weak.upgrade().is_none());

    // Resources belong to the state, not whichever interpreter reduces it.
    // This is real owner teardown, without dismantling a completion action.
    let other_backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let other_calls = Arc::clone(&other_backend.load_save_calls);
    let (_, interpreter) = SharedDocument::new(vec![11], other_backend, Bytes);
    let other_session = interpreter.session();
    let runtime = DeterministicRuntime::with_step_budget(64);
    let store = Store::new(state, interpreter, runtime.runtime());
    futures_executor::block_on(runtime.run(async {
        store
            .send(super::SharedDocumentAction::reload())
            .await
            .unwrap()
            .finish()
            .await;
        store
            .read(|state| {
                assert_eq!(state.value(), &[7]);
                assert_eq!(state.revision(), 0);
                assert!(!state.is_loading());
                assert!(!state.document().is_aborted());
            })
            .await
            .unwrap();
        store
            .send(super::SharedDocumentAction::abort())
            .await
            .unwrap()
            .finish()
            .await;
        store
            .read(|state| {
                assert_eq!(state.value(), &[7]);
                assert_eq!(state.revision(), 0);
                assert_eq!(state.acknowledged_revision(), None);
                assert!(!state.is_loading());
                assert!(state.document().is_aborted());
            })
            .await
            .unwrap();
        store.shutdown().await.unwrap();
        other_session.close().await.unwrap();
    }))
    .unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(other_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn retained_backend_waker_is_inert_after_closed_session_teardown() {
    let backend = Arc::new(ControlledClose::default());
    let session = SharedDocumentSession::new(Arc::clone(&backend), None);
    let weak_session = Arc::downgrade(&session.inner);
    let notifications = Arc::new(WakeCount::default());
    let waker = Waker::from(Arc::clone(&notifications));
    let mut context = Context::from_waker(&waker);
    let mut close = Box::pin(session.close());

    assert!(close.as_mut().poll(&mut context).is_pending());
    let retained = backend.wake.lock().unwrap().as_ref().unwrap().clone();
    retained.wake_by_ref();
    assert_eq!(notifications.0.load(Ordering::SeqCst), 1);

    backend.ready.store(true, Ordering::SeqCst);
    assert!(matches!(
        close.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(backend.polls.load(Ordering::SeqCst), 2);
    drop(close);
    drop(session);
    assert!(weak_session.upgrade().is_none());

    // This is the actual backend-supplied waker, retained across successful
    // close and final session destruction, not a constructed empty Weak.
    let before = notifications.0.load(Ordering::SeqCst);
    retained.wake_by_ref();
    retained.wake();
    assert_eq!(notifications.0.load(Ordering::SeqCst), before);
    assert_eq!(backend.polls.load(Ordering::SeqCst), 2);
}

#[test]
fn duplicate_load_response_panics_and_preserves_first_result() {
    let (reply, response) = async_channel::bounded(1);
    reply.try_send(Ok(Some(7_u32))).unwrap();
    let mut effect = Some(SharedDocument::<u32>::respond(reply, Ok(Some(11))).map(|_| ()));
    let runtime = DeterministicRuntime::with_step_budget(64);
    let reducer = Reduce::new(move |(): &mut (), (): &(), _| effect.take().unwrap());
    let store = Store::new((), reducer, runtime.runtime());
    let admission = store.try_send(()).unwrap();

    // Inject a second response into a genuinely full reply channel.
    let panic = catch_unwind(AssertUnwindSafe(|| runtime.run_until_stalled()))
        .expect_err("duplicate load response must panic");
    drop(admission);
    drop(store);
    drop(runtime);

    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"document load resolved twice")
    );
    assert_eq!(response.try_recv().unwrap().unwrap(), Some(7));
}

struct Bytes;

impl crate::Codec<Vec<u8>> for Bytes {
    type Error = io::Error;

    fn encode(&self, value: &Vec<u8>) -> Result<Vec<u8>, Self::Error> {
        Ok(value.clone())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, Self::Error> {
        Ok(bytes.to_vec())
    }
}

#[test]
fn session_validation_rejects_a_closed_but_still_owned_session() {
    let backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let calls = Arc::clone(&backend.load_save_calls);
    let (state, reducer) = SharedDocument::new(vec![7], backend, Bytes);
    let session = reducer.session();
    let weak = Arc::downgrade(&session.inner);
    SharedDocument::validate_session(&state, &weak).unwrap();

    // Exercise the private validator after actual close, not a public race
    // between the reducer's outer admission check and this recheck.
    futures_executor::block_on(session.close()).unwrap();
    assert!(weak.upgrade().is_some());
    let Err(error) = SharedDocument::validate_session(&state, &weak) else {
        panic!("closed session passed validation");
    };
    assert!(matches!(error.kind, KeyErrorKind::Closed));
    assert!(error.is_session());
    assert_eq!(state.value(), &[7]);
    assert_eq!(state.revision(), 0);
    assert!(!state.is_loading());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(reducer);
    drop(session);
    assert!(weak.upgrade().is_none());
}

#[test]
fn reload_rejects_closed_retained_session_before_backend_admission() {
    let backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let calls = Arc::clone(&backend.load_save_calls);
    let (mut state, mut reducer) = SharedDocument::new(vec![7], backend, Bytes);
    let session = reducer.session();
    let retained = Arc::clone(&session.inner);
    assert!(retained.open.load(Ordering::Acquire));

    // This schedules the private helper boundary, not a public reducer race.
    // No owner is attached; real close fences the same session retained by
    // reduction without changing the document's loading or closing state.
    futures_executor::block_on(session.close()).unwrap();
    assert!(!retained.open.load(Ordering::Acquire));
    drop(reducer.reload(&mut state, &retained, None));

    assert_eq!(state.value(), &[7]);
    assert_eq!(state.revision(), 0);
    assert_eq!(state.acknowledged_revision(), None);
    assert_eq!(state.backend_revision(), None);
    assert!(!state.is_loading());
    assert!(!state.document().is_aborted());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "keeps cancellation phases, delivery and physical join in one lifecycle trace"
)]
fn terminal_fence_preserves_cancellation_during_delivery_teardown() {
    use futures_executor::block_on;
    use rca_core::{ActionPath, Reducer, StatePath};
    use rca_test::controlled_future;

    use super::{
        SharedDocumentAction, SharedDocumentOwner, SharedDocumentState, SharedKind,
        SubscriptionPhase,
    };
    use crate::SharedUpdate;

    let runtime = DeterministicRuntime::with_step_budget(64);
    let backend = ControlledClose {
        ready: AtomicBool::new(true),
        ..ControlledClose::default()
    };
    let (state, mut reducer) = SharedDocument::new(vec![7], backend, Bytes);
    let session = reducer.session();
    let delivered = Arc::new(AtomicUsize::new(0));
    let delivering = Arc::clone(&delivered);
    let reducer = Reduce::new(
        move |state: &mut SharedDocumentState<Vec<u8>>,
              action: &SharedDocumentAction<Vec<u8>>,
              context| {
            if matches!(
                &action.0,
                SharedKind::ExternalLoad { .. } | SharedKind::ProducerTerminal { .. }
            ) {
                delivering.fetch_add(1, Ordering::SeqCst);
            }
            reducer.reduce(state, action, context)
        },
    );
    let store = Store::new(state, reducer, runtime.runtime());
    let owner = SharedDocumentOwner::new(
        store.scope(
            StatePath::new(|state: &SharedDocumentState<Vec<u8>>| state, |state| state),
            ActionPath::new(
                |action: &SharedDocumentAction<Vec<u8>>| Some(action),
                |action| action,
            ),
        ),
        Clone::clone,
        session,
    );
    runtime.run_until_stalled().unwrap();

    let (completion, join) = controlled_future::<Result<(), io::Error>>();
    let join_owner = Arc::new(());
    let weak_join = Arc::downgrade(&join_owner);
    let payload = Arc::new(());
    let weak_payload = Arc::downgrade(&payload);
    let cancellations = Arc::new(AtomicUsize::new(0));
    let cancelling = Arc::clone(&cancellations);
    let callback_owner = Arc::new(());
    let weak_callback = Arc::downgrade(&callback_owner);
    let callback_registration = Arc::new(Mutex::new(None::<std::sync::Weak<super::Registration>>));
    let cancellation_registration = Arc::clone(&callback_registration);
    let mappings = Arc::new(AtomicUsize::new(0));
    let mapping = Arc::clone(&mappings);
    let mut endpoint = None;
    let guard = owner
        .observe_updates(
            |producer| {
                endpoint = Some(producer);
                (
                    SharedUpdate::Present(payload),
                    move || {
                        let registration = cancellation_registration
                            .lock()
                            .unwrap()
                            .as_ref()
                            .unwrap()
                            .upgrade()
                            .unwrap();
                        drop(registration.commit.try_lock().unwrap());
                        drop(registration.phase.try_lock().unwrap());
                        assert!(registration.status().is_cancelled());
                        registration.cancel();
                        cancelling.fetch_add(1, Ordering::SeqCst);
                        drop(callback_owner);
                    },
                    async move {
                        let result = join.await.map_err(io::Error::other)?;
                        drop(join_owner);
                        result
                    },
                )
            },
            move |_| {
                mapping.fetch_add(1, Ordering::SeqCst);
                None
            },
        )
        .unwrap();
    let endpoint = endpoint.unwrap();
    let weak_registration = Arc::downgrade(&guard.registration);
    *callback_registration.lock().unwrap() = Some(std::sync::Weak::clone(&weak_registration));

    // The ordered read finishes in the actor batch that admits Observe.
    // Newly spawned delivery belongs to the next deterministic task batch.
    assert_eq!(
        block_on(runtime.run(store.read(|state| state.producers.len())))
            .unwrap()
            .unwrap(),
        1
    );
    assert!(guard.status().is_active());
    assert_eq!(mappings.load(Ordering::SeqCst), 0);
    assert!(weak_payload.upgrade().is_some());
    assert!(weak_callback.upgrade().is_some());

    // The cause and fence now commit together. Delivery can run before
    // provider cancellation, but cannot replace Cancelled with Ended.
    assert_eq!(cancellations.load(Ordering::SeqCst), 0);
    guard.registration.terminate(SubscriptionPhase::Cancelled);
    runtime.run_until_stalled().unwrap();

    assert_eq!(mappings.load(Ordering::SeqCst), 0);
    assert_eq!(delivered.load(Ordering::SeqCst), 0);
    assert!(weak_payload.upgrade().is_none());
    assert!(weak_callback.upgrade().is_none());
    assert!(guard.status().is_cancelled());
    assert!(guard.status().error().is_none());
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
    assert!(
        endpoint
            .publish(SharedUpdate::Present(Arc::new(())))
            .is_err()
    );
    assert!(!endpoint.finish());
    assert_eq!(
        block_on(runtime.run(store.read(|state| (
            state.value().clone(),
            state.revision(),
            state.is_loading(),
            state.load_error().is_some(),
        ))))
        .unwrap()
        .unwrap(),
        (vec![7], 0, false, false)
    );

    guard.cancel();
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
    assert!(weak_join.upgrade().is_some());
    let mut closing = Box::pin(owner.close());
    let mut context = Context::from_waker(Waker::noop());
    assert!(closing.as_mut().poll(&mut context).is_pending());
    runtime.run_until_stalled().unwrap();
    assert!(closing.as_mut().poll(&mut context).is_pending());
    assert!(weak_join.upgrade().is_some());
    completion.complete(Ok(())).unwrap();
    assert!(matches!(
        closing.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    drop(closing);
    assert!(weak_join.upgrade().is_none());
    block_on(runtime.run(store.shutdown())).unwrap().unwrap();
    guard.cancel();
    assert!(guard.status().is_cancelled());
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
    drop(guard);
    assert!(weak_registration.upgrade().is_none());
}

#[test]
fn completed_registration_survives_late_delivery_teardown() {
    let registration = super::Registration::new();
    let delivery = super::ProducerDelivery {
        registration: Arc::clone(&registration),
        completed: false,
    };

    registration.finish();
    drop(delivery);
    registration.cancel();

    assert!(!registration.active.load(Ordering::Acquire));
    assert!(registration.status().is_finished());
    assert!(registration.status().error().is_none());
}

#[test]
fn original_failure_survives_late_delivery_teardown() {
    let registration = super::Registration::new();
    let delivery = super::ProducerDelivery {
        registration: Arc::clone(&registration),
        completed: false,
    };

    registration.fail(DocumentKeyError::caused(
        KeyErrorKind::Producer,
        io::Error::from_raw_os_error(73),
    ));
    drop(delivery);
    registration.cancel();

    assert!(!registration.active.load(Ordering::Acquire));
    let status = registration.status();
    let failure = status.error().unwrap();
    assert!(!failure.is_ended());
    assert_eq!(
        failure
            .error()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap()
            .raw_os_error(),
        Some(73)
    );
}

#[test]
fn earlier_ended_survives_reentrant_discarded_failure_drop() {
    #[derive(Debug)]
    struct ReentrantFailure {
        registration: std::sync::Weak<super::Registration>,
        drops: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for ReentrantFailure {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("reentrant failure")
        }
    }

    impl std::error::Error for ReentrantFailure {}

    impl Drop for ReentrantFailure {
        fn drop(&mut self) {
            let registration = self.registration.upgrade().unwrap();
            drop(registration.commit.try_lock().unwrap());
            drop(registration.phase.try_lock().unwrap());
            assert!(registration.status().error().unwrap().is_ended());
            registration.cancel();
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    let registration = super::Registration::new();
    let drops = Arc::new(AtomicUsize::new(0));
    registration.fail(DocumentKeyError::new(KeyErrorKind::Ended));
    registration.fail(DocumentKeyError::caused(
        KeyErrorKind::Producer,
        ReentrantFailure {
            registration: Arc::downgrade(&registration),
            drops: Arc::clone(&drops),
        },
    ));
    registration.finish();
    registration.cancel();

    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(!registration.active.load(Ordering::Acquire));
    assert!(registration.status().error().unwrap().is_ended());
}
