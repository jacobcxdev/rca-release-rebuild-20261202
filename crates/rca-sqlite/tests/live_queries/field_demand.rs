//! Checks which search fields still evaluate SQL when the application changes mode.

use std::sync::{Arc, atomic::Ordering};

use rca_sqlite::{Database, FieldReader, FieldState, LiveField};

use super::{Search, Visible, bounded, expected, next, open, ready, write};

/// This new, unfiltered key is last in this reader's managed refresh pass.
/// Its next publication fences earlier registered keys, even if none changed value.
fn commit(db: &Database, sql: &'static str) {
    let mut fence = bounded(db.observe_latest(Visible)).unwrap();
    assert_eq!(*next(&mut fence), 1);
    write(db, sql);
    assert_eq!(*next(&mut fence), 1);
}

fn rows(reader: &mut FieldReader<Vec<i32>>) -> Arc<Vec<i32>> {
    let state = bounded(reader.next()).expect("field owner was dropped");
    match state {
        FieldState::Observed(query) => ready(query),
        other => panic!("expected observed rows, received {other:?}"),
    }
}

#[test]
fn results_suggestions_and_idle_select_only_the_sql_their_consumers_need() {
    let dir = tempfile::tempdir().unwrap();
    let (db, oracle) = open(&dir.path().join("demand.sqlite"));
    let results = LiveField::new();
    let suggestions = LiveField::new();
    let mut saved_results = results.reader();
    let mut saved_suggestions = suggestions.reader();
    let sun = Search::new("sun");
    let moon = Search::new("moon");
    let calls = || {
        (
            sun.calls.load(Ordering::Relaxed),
            moon.calls.load(Ordering::Relaxed),
        )
    };

    assert!(bounded(results.replace(&db, sun.clone())));
    assert_eq!(*rows(&mut saved_results), [10]);
    assert!(matches!(saved_suggestions.snapshot(), FieldState::Idle));
    let initial = calls();
    assert_eq!(initial, (1, 0));
    commit(&db, "UPDATE lists SET visible=1 WHERE id=2");
    assert_eq!(*rows(&mut saved_results), expected(&oracle, "sun"));
    let active = calls();
    assert!(active.0 > initial.0);
    assert_eq!(active.1, 0);

    // A separate consumer still needs results after this screen switches to suggestions.
    let mut independent = bounded(db.observe(sun.clone())).unwrap();
    assert_eq!(*next(&mut independent), [10, 20]);
    results.clear();
    assert!(bounded(suggestions.replace(&db, moon.clone())));
    assert!(matches!(saved_results.snapshot(), FieldState::Idle));
    assert_eq!(*rows(&mut saved_suggestions), [30]);
    let shared = calls();
    commit(&db, "UPDATE words SET body='moon' WHERE rowid=10");
    assert_eq!(*next(&mut independent), expected(&oracle, "sun"));
    assert_eq!(*rows(&mut saved_suggestions), expected(&oracle, "moon"));
    let refreshed = calls();
    assert!(refreshed.0 > shared.0 && refreshed.1 > shared.1);

    drop(independent);
    bounded(db.read_with(|_| Ok(()))).unwrap();
    let suggestions_only = calls();
    commit(&db, "UPDATE words SET body='sun' WHERE rowid=30");
    assert_eq!(*rows(&mut saved_suggestions), [10]);
    assert!(matches!(saved_results.snapshot(), FieldState::Idle));
    let refreshed = calls();
    assert_eq!(refreshed.0, suggestions_only.0);
    assert!(refreshed.1 > suggestions_only.1);

    suggestions.clear();
    bounded(db.read_with(|_| Ok(()))).unwrap();
    let idle = calls();
    commit(&db, "UPDATE words SET body='moon' WHERE rowid=20");
    assert!(matches!(saved_results.snapshot(), FieldState::Idle));
    assert!(matches!(saved_suggestions.snapshot(), FieldState::Idle));
    assert_eq!(calls(), idle);

    assert!(bounded(results.replace(&db, sun.clone())));
    assert_eq!(*rows(&mut saved_results), [30]);
    let rebound = calls();
    assert!(rebound.0 > idle.0);
    assert_eq!(rebound.1, idle.1);
    commit(&db, "UPDATE words SET body='sun' WHERE rowid=10");
    assert_eq!(*rows(&mut saved_results), expected(&oracle, "sun"));
    assert!(matches!(saved_suggestions.snapshot(), FieldState::Idle));
    let refreshed = calls();
    assert!(refreshed.0 > rebound.0);
    assert_eq!(refreshed.1, idle.1);
    bounded(db.close()).unwrap();
}
