//! Exercises a query effect inside an optional child of one long-lived parent Store.

use std::sync::{Arc, mpsc};

use diesel::connection::SimpleConnection;
use futures_executor::block_on;
use rca::{ActionPath, Effect, OptionalStatePath, Reduce, TestStore, if_some};
use rca_sqlite::rca::QueryUpdate;

use super::{
    Action, ById, DbKey, Feature, Reading, Status, View, await_delivery, database, status, visible,
};

enum Parent {
    Mount,
    Remove,
    Child(Action),
}

type Screen = Option<[View; 2]>;
type Host = TestStore<Screen, Parent, Option<(Status, usize)>>;

fn receive(host: &mut Host, expected: i32) -> QueryUpdate<Reading> {
    await_delivery(|| {
        let mut delivered = None;
        let _task = block_on(host.receive_with(
            |action| match action {
                Parent::Child(Action::Deliver(0, update))
                    if status(update.state()) == Status::Ready(expected) =>
                {
                    delivered = Some(update.clone());
                    true
                }
                _ => false,
            },
            |view| {
                let (state, accepted) = view.as_mut().unwrap();
                *state = Status::Ready(expected);
                *accepted += 1;
            },
        ))?;
        Ok(delivered.unwrap())
    })
}

#[test]
fn optional_removal_releases_the_lease_and_remount_rejects_the_old_delivery() {
    let (_dir, db) = database();
    let reducer = if_some(
        Reduce::new(|screen: &mut Screen, action: &Parent, _| {
            match action {
                Parent::Mount => *screen = Some(<[View; 2]>::default()),
                Parent::Remove => *screen = None,
                Parent::Child(_) => {}
            }
            Effect::none()
        }),
        OptionalStatePath::new(Option::as_ref, Option::as_mut),
        ActionPath::new(
            |input: &Parent| match input {
                Parent::Child(action) => Some(action),
                Parent::Mount | Parent::Remove => None,
            },
            Parent::Child,
        ),
        Feature,
    );
    let mut host = TestStore::projected_builder(None, reducer, |screen: &Screen| {
        screen.as_ref().map(|views| visible(&views[0]))
    })
    .with_dependency::<DbKey>(db.clone())
    .build();
    let start = |host: &mut Host| {
        let _mount =
            block_on(host.send_with(Parent::Mount, |view| *view = Some((Status::Idle, 0))))
                .unwrap();
        block_on(
            host.send_with(Parent::Child(Action::Bind(0, ById(1))), |view| {
                *view = Some((Status::Loading, 0));
            }),
        )
        .unwrap()
    };

    let first = start(&mut host);
    let stale = receive(&mut host, 17);
    let (retain, saved) = mpsc::channel();
    block_on(host.assert_state(move |screen| {
        retain
            .send(screen.as_ref().unwrap()[0].slot.clone())
            .unwrap();
    }))
    .unwrap();
    let saved = saved.recv().unwrap();
    assert!(!first.is_finished());
    let _remove = block_on(host.send_with(Parent::Remove, |view| *view = None)).unwrap();
    block_on(first.finish()).unwrap();

    let second = start(&mut host);
    let current = receive(&mut host, 17);
    // Same Store, database, request and rows. A lingering old lease would reuse
    // the old answer; the retained state and action must keep only its value.
    assert!(!Arc::ptr_eq(
        saved.state().unwrap().last_good().unwrap(),
        current.state().last_good().unwrap()
    ));
    block_on(db.write(|conn| conn.batch_execute("UPDATE readings SET value = 23 WHERE id = 1")))
        .unwrap();
    let _current = receive(&mut host, 23);
    let _replay = block_on(host.send(Parent::Child(Action::Deliver(0, stale)))).unwrap();
    assert_eq!(status(saved.state().unwrap()), Status::Ready(17));

    let _remove = block_on(host.send_with(Parent::Remove, |view| *view = None)).unwrap();
    block_on(second.finish()).unwrap();
    block_on(host.finish()).unwrap();
    block_on(db.close()).unwrap();
}
