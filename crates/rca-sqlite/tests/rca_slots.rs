//! Routes real database results through two independently bound headless RCA slots.

#[path = "rca_slots/remount.rs"]
mod remount;

use std::pin::pin;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use diesel::{connection::SimpleConnection, prelude::*};
use futures_executor::block_on;
use rca::{DependencyKey, Effect, Reduce, ReduceContext, Reducer, TestStore, TestStoreError};
use rca_sqlite::rca::{QuerySlot, QueryUpdate};
use rca_sqlite::{Database, ErrorKind, Observation, QueryState, ReadResult, Request};

diesel::table! {
    readings (id) {
        id -> Integer,
        value -> Integer,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct ById(i32);

// Latest-value requests must also work for answers without Clone, Debug, or Eq.
struct Reading(i32);

impl Request for ById {
    type Output = Reading;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Reading> {
        let value = readings::table
            .find(self.0)
            .select(readings::value)
            .first(conn)?;
        Ok(Reading(value))
    }
}

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = block_on(
        Database::builder(dir.path().join("readings.sqlite"))
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE readings(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
                     INSERT INTO readings VALUES (1, 17), (3, 31);",
                )
            })
            .open(),
    )
    .unwrap();
    (dir, db)
}

struct DbKey;
impl DependencyKey for DbKey {
    type Value = Database;
}

#[derive(Default)]
struct View {
    slot: QuerySlot<Reading>,
    accepted: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    Idle,
    Loading,
    Ready(i32),
    Failed(ErrorKind, Option<i32>),
    Closed(Option<ErrorKind>, Option<i32>),
}

fn status(state: &QueryState<Reading>) -> Status {
    match state {
        QueryState::Ready(row) => Status::Ready(row.0),
        QueryState::Failed(error, last) => Status::Failed(error.kind(), last.as_ref().map(|r| r.0)),
        QueryState::Closed(cause, last) => Status::Closed(
            cause.as_ref().map(rca_sqlite::Error::kind),
            last.as_ref().map(|r| r.0),
        ),
    }
}

enum Action {
    Bind(usize, ById),
    Deliver(usize, QueryUpdate<Reading>),
    Follow(usize, ById),
    Handoff(usize, QueryUpdate<Reading>),
    Refresh(usize),
    RefreshSaved(QuerySlot<Reading>),
    Close(usize),
}

struct Feature;

impl Reducer for Feature {
    type Action = Action;
    type State = [View; 2];

    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Action,
        context: &mut ReduceContext<'_>,
    ) -> Effect<Action> {
        match *action {
            Action::Bind(side, key) => state[side].slot.replace_latest(
                context.dependency::<DbKey>().clone(),
                key,
                move |update| Action::Deliver(side, update),
            ),
            Action::Follow(side, key) => state[side].slot.replace_latest(
                context.dependency::<DbKey>().clone(),
                key,
                move |update| Action::Handoff(side, update),
            ),
            Action::Deliver(side, ref update) | Action::Handoff(side, ref update) => {
                let view = &mut state[side];
                if view.slot.apply(update) {
                    view.accepted += 1;
                    if matches!(action, Action::Handoff(..)) {
                        return view.slot.replace_latest(
                            context.dependency::<DbKey>().clone(),
                            ById(3),
                            move |next| Action::Deliver(side, next),
                        );
                    }
                }
                Effect::none()
            }
            Action::Refresh(side) => state[side].slot.refresh(),
            Action::RefreshSaved(ref saved) => saved.refresh(),
            Action::Close(side) => state[side].slot.close(),
        }
    }
}

type Slots = TestStore<[View; 2], Action, [(Status, usize); 2]>;

fn store(db: &Database) -> Slots {
    TestStore::projected_builder(<[View; 2]>::default(), Feature, |views| {
        views.each_ref().map(visible)
    })
    .with_dependency::<DbKey>(db.clone())
    .build()
}

fn visible(view: &View) -> (Status, usize) {
    let state = match view.slot.state() {
        Some(query) => status(query),
        None if view.slot.is_loading() => Status::Loading,
        None => Status::Idle,
    };
    (state, view.accepted)
}

fn bind(store: &mut Slots, side: usize, key: i32) {
    let _task = block_on(store.send_with(Action::Bind(side, ById(key)), |views| {
        views[side].0 = Status::Loading;
    }))
    .unwrap();
}

fn snapshot(store: &Slots, side: usize) -> QuerySlot<Reading> {
    let (send, saved) = mpsc::channel();
    block_on(store.assert_state(move |views| send.send(views[side].slot.clone()).unwrap()))
        .unwrap();
    saved.recv().unwrap()
}

/// Drives the Store while the database worker runs independently. Only a
/// matched delivery counts as success; the deadline only bounds failure.
fn await_delivery<T>(mut receive: impl FnMut() -> Result<T, TestStoreError>) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match receive() {
            Ok(value) => return value,
            Err(error) if error.is_no_received_action() && Instant::now() < deadline => {
                thread::yield_now();
            }
            Err(error) => panic!("waiting for a database action: {error}"),
        }
    }
}

fn receive(
    store: &mut Slots,
    side: usize,
    expected: Status,
    installed: Status,
) -> QueryUpdate<Reading> {
    await_delivery(|| {
        let mut received = None;
        let _task = block_on(store.receive_with(
            |action| match action {
                Action::Deliver(index, update) | Action::Handoff(index, update)
                    if *index == side && status(update.state()) == expected =>
                {
                    received = Some(update.clone());
                    true
                }
                _ => false,
            },
            |views| {
                views[side].0 = installed;
                views[side].1 += 1;
            },
        ))?;
        Ok(received.unwrap())
    })
}

fn close(store: &mut Slots, side: usize) {
    let _task =
        block_on(store.send_with(Action::Close(side), |views| views[side].0 = Status::Idle))
            .unwrap();
}

#[test]
fn repeated_keys_reject_old_actions_and_cancel_only_their_own_subscription() {
    let (_dir, db) = database();
    let mut store = store(&db);
    let ready = Status::Ready(17);
    bind(&mut store, 0, 1);
    let original = receive(&mut store, 0, ready, ready);
    bind(&mut store, 1, 1);
    let sibling = receive(&mut store, 1, ready, ready);
    let saved = snapshot(&store, 0);
    assert!(Arc::ptr_eq(
        original.state().last_good().unwrap(),
        sibling.state().last_good().unwrap(),
    ));

    bind(&mut store, 0, 2);
    let missing = Status::Failed(ErrorKind::NotFound, None);
    let old_failure = receive(&mut store, 0, missing, missing);
    bind(&mut store, 0, 1);
    let rebound = receive(&mut store, 0, ready, ready);
    // Even an immediately repeated key denotes a new binding.
    bind(&mut store, 0, 1);
    receive(&mut store, 0, ready, ready);
    for stale in [original, sibling, old_failure, rebound.clone()] {
        let _task = block_on(store.send(Action::Deliver(0, stale))).unwrap();
    }

    close(&mut store, 0);
    let _task = block_on(store.send(Action::Deliver(0, rebound))).unwrap();
    // The sibling still owns the entry. A retired slot must not refresh it.
    let mut peer = block_on(db.observe_latest(ById(1))).unwrap();
    let _initial = block_on(peer.next()).unwrap();
    let refresh = block_on(store.send(Action::RefreshSaved(saved))).unwrap();
    assert_eq!(block_on(db.read(ById(1))).unwrap().0, 17);
    block_on(refresh.finish()).unwrap();
    assert!(
        pin!(peer.next())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(peer);
    block_on(db.write(|conn| conn.batch_execute("UPDATE readings SET value = 23 WHERE id = 1")))
        .unwrap();
    let changed = Status::Ready(23);
    receive(&mut store, 1, changed, changed);

    block_on(db.close()).unwrap();
    let terminal = Status::Closed(None, Some(23));
    receive(&mut store, 1, terminal, terminal);
    close(&mut store, 1);
    bind(&mut store, 1, 1);
    let rejected = Status::Failed(ErrorKind::Closed, None);
    receive(&mut store, 1, rejected, rejected);
    block_on(store.finish()).unwrap();
}

#[test]
fn replacement_from_a_delivered_action_outlives_the_cancelled_effect() {
    let (_dir, db) = database();
    let mut store = store(&db);
    let _task = block_on(store.send_with(Action::Follow(0, ById(1)), |views| {
        views[0].0 = Status::Loading;
    }))
    .unwrap();
    receive(&mut store, 0, Status::Ready(17), Status::Loading);
    let ready = Status::Ready(31);
    receive(&mut store, 0, ready, ready);

    let _task = block_on(store.send(Action::Refresh(0))).unwrap();
    receive(&mut store, 0, ready, ready);
    close(&mut store, 0);
    block_on(store.finish()).unwrap();
    block_on(db.close()).unwrap();
}

#[test]
fn idle_and_loading_slots_do_not_refresh_and_debug_omits_the_answer() {
    const PRIVATE_VALUE: i32 = 719_053_609;
    let (_dir, db) = database();
    block_on(db.write(|conn| {
        diesel::update(readings::table.find(1))
            .set(readings::value.eq(PRIVATE_VALUE))
            .execute(conn)
    }))
    .unwrap();
    let mut store = store(&db);
    let idle = snapshot(&store, 0);
    assert!(idle.is_idle());
    bind(&mut store, 0, 1);
    // The Store holds the first delivery until receive, even if SQL has finished.
    let loading = snapshot(&store, 0);
    assert!(!loading.is_idle() && loading.is_loading());
    let ready = Status::Ready(PRIVATE_VALUE);
    let update = receive(&mut store, 0, ready, ready);
    let visible = snapshot(&store, 0);
    assert!(!visible.is_idle() && !visible.is_loading());
    for rendered in [format!("{visible:?}"), format!("{update:?}")] {
        assert!(rendered.contains("Ready"));
        assert!(!rendered.contains(&PRIVATE_VALUE.to_string()));
    }

    // The loading snapshot's binding now has a working refresh handle. Using
    // that snapshot to refresh must still be a no-op for the live query.
    let mut peer = block_on(db.observe_latest(ById(1))).unwrap();
    let _initial = block_on(peer.next()).unwrap();
    for saved in [idle, loading] {
        let refresh = block_on(store.send(Action::RefreshSaved(saved))).unwrap();
        assert_eq!(block_on(db.read(ById(1))).unwrap().0, PRIVATE_VALUE);
        block_on(refresh.finish()).unwrap();
        assert!(
            pin!(peer.next())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }

    block_on(db.close()).unwrap();
    let closed = Status::Closed(None, Some(PRIVATE_VALUE));
    receive(&mut store, 0, closed, closed);
    assert!(!snapshot(&store, 0).is_idle());
    close(&mut store, 0);
    assert!(snapshot(&store, 0).is_idle());
    block_on(store.finish()).unwrap();
}

#[test]
fn a_passive_reader_retains_one_live_lease_but_old_answers_do_not() {
    let (_dir, db) = database();
    let reader = block_on(db.observe_latest(ById(1))).unwrap().into_shared();
    let retained = reader.clone();
    drop(reader);
    let first = retained.read(Observation::snapshot).unwrap();
    let peer = block_on(db.observe_latest(ById(1))).unwrap();
    assert!(Arc::ptr_eq(
        first.last_good().unwrap(),
        peer.snapshot().last_good().unwrap(),
    ));

    block_on(db.write(|conn| conn.batch_execute("UPDATE readings SET value = 42 WHERE id = 1")))
        .unwrap();
    let refreshed = block_on(peer.refresh());
    assert_eq!(status(&refreshed), Status::Ready(42));
    drop(peer);
    let current = retained.read(Observation::snapshot).unwrap();
    assert_eq!(status(&first), Status::Ready(17));
    assert_eq!(status(&current), Status::Ready(42));

    drop(retained);
    let next = block_on(db.observe_latest(ById(1))).unwrap();
    let new_answer = next.snapshot();
    assert_eq!(status(&new_answer), Status::Ready(42));
    assert!(!Arc::ptr_eq(
        current.last_good().unwrap(),
        new_answer.last_good().unwrap(),
    ));
    let reader = next.into_shared();
    block_on(db.close()).unwrap();
    assert_eq!(
        status(&reader.read(Observation::snapshot).unwrap()),
        Status::Closed(None, Some(42)),
    );
}

#[test]
fn rejected_delivery_finishes_observation_and_releases_the_subscription() {
    let (_dir, db) = database();
    let peer = block_on(db.observe_latest(ById(1))).unwrap();
    let previous = peer.snapshot();
    let mut store = TestStore::projected_builder(<[View; 2]>::default(), Feature, |views| {
        (views[0].slot.is_loading(), views[0].accepted)
    })
    .with_dependency::<DbKey>(db.clone())
    .with_exhaustivity(rca::Exhaustivity::NonExhaustive)
    .build();

    let task = block_on(store.send_with(Action::Bind(0, ById(1)), |view| view.0 = true)).unwrap();
    // Reject the send while the observation is still running. Neither feature
    // close nor Store shutdown is responsible for ending this effect.
    await_delivery(|| block_on(store.skip_received()));
    block_on(task.finish()).unwrap();
    block_on(store.assert_state(|views| {
        assert!(views[0].slot.is_loading());
        assert_eq!(views[0].accepted, 0);
    }))
    .unwrap();
    drop(peer);
    let next = block_on(db.observe_latest(ById(1))).unwrap();
    assert_eq!(status(&next.snapshot()), Status::Ready(17));
    assert!(!Arc::ptr_eq(
        previous.last_good().unwrap(),
        next.snapshot().last_good().unwrap()
    ));
    block_on(store.finish()).unwrap();
    block_on(db.close()).unwrap();
}

/// Different cut-offs can currently select the same last reading.
#[derive(PartialEq, Eq, Hash)]
struct Through(i32);

impl Request for Through {
    type Output = i32;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<i32> {
        Ok(readings::table
            .filter(readings::id.le(self.0))
            .order_by(readings::id.desc())
            .select(readings::value)
            .first(conn)?)
    }
}

enum Distinct {
    Bind(usize, i32),
    Update(usize, QueryUpdate<i32>),
    Refresh,
    Close(usize),
}

#[test]
fn distinct_slots_compare_the_visible_answer_and_suppress_equal_refreshes() {
    let (_dir, db) = database();
    let feature =
        Reduce::new(
            |slots: &mut [QuerySlot<i32>; 2], action: &Distinct, ctx| match *action {
                Distinct::Bind(side, end) => slots[side].replace(
                    ctx.dependency::<DbKey>().clone(),
                    Through(end),
                    move |update| Distinct::Update(side, update),
                ),
                Distinct::Update(side, ref update) => {
                    assert!(slots[side].apply(update));
                    Effect::none()
                }
                Distinct::Refresh => slots[0].refresh(),
                Distinct::Close(side) => slots[side].close(),
            },
        );
    let mut store =
        TestStore::projected_builder([QuerySlot::new(), QuerySlot::new()], feature, |slots| {
            slots.each_ref().map(|slot| {
                (
                    slot.is_loading(),
                    slot.state().and_then(QueryState::last_good).map(|v| **v),
                )
            })
        })
        .with_dependency::<DbKey>(db.clone())
        .build();

    for (side, end) in [(0, 1), (1, 2)] {
        let _task = block_on(store.send_with(Distinct::Bind(side, end), |views| {
            views[side] = (true, None);
        }))
        .unwrap();
        if side == 0 {
            block_on(store.assert_state(|slots| {
                assert!(slots[0].is_loading() && slots[1].is_idle());
                assert_ne!(
                    slots[0], slots[1],
                    "both lack an answer but only one is loading"
                );
            }))
            .unwrap();
        }
        let _task = await_delivery(|| {
            block_on(store.receive_with(
                |action| matches!(action, Distinct::Update(index, _) if *index == side),
                |views| views[side] = (false, Some(17)),
            ))
        });
    }
    block_on(store.assert_state(|slots| {
        assert_eq!(slots[0], slots[1]);
        let [a, b] = slots
            .each_ref()
            .map(|slot| slot.state().unwrap().last_good().unwrap());
        assert!(!Arc::ptr_eq(a, b));
    }))
    .unwrap();
    let _task =
        block_on(store.send_with(Distinct::Close(1), |views| views[1] = (false, None))).unwrap();

    let mut latest = block_on(db.observe_latest(Through(1))).unwrap();
    let _initial = block_on(latest.next()).unwrap();
    let refreshed = block_on(store.send(Distinct::Refresh)).unwrap();
    // The deterministic runtime has submitted the refresh. This later reader
    // job and the finished task together establish that SQLite processed it.
    assert_eq!(block_on(db.read(Through(1))).unwrap(), 17);
    block_on(refreshed.finish()).unwrap();
    let second = pin!(latest.next()).poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(second, Poll::Ready(Some(QueryState::Ready(v))) if *v == 17));
    let absent = block_on(store.receive(|_| true))
        .expect_err("the distinct slot must not deliver the equal value");
    assert!(absent.is_no_received_action());

    block_on(db.write(|conn| conn.batch_execute("UPDATE readings SET value = 19 WHERE id = 1")))
        .unwrap();
    let _task = await_delivery(|| {
        block_on(store.receive_with(
            |action| matches!(action, Distinct::Update(0, _)),
            |views| views[0] = (false, Some(19)),
        ))
    });
    let _task =
        block_on(store.send_with(Distinct::Close(0), |views| views[0] = (false, None))).unwrap();
    block_on(store.finish()).unwrap();
    block_on(db.close()).unwrap();
}
