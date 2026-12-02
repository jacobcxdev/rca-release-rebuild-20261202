//! Uses named SQLite relations in recursive reads and committed deletes.

mod bindings;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use diesel::{connection::InstrumentationEvent, prelude::*, sql_types::Integer};
use futures_executor::block_on;
use rca_sqlite::{
    Database, QueryFamily, QueryState,
    relational::{cte, recursive, recursive_union},
};
use rusqlite::Connection as Oracle;

diesel::table! {
    links(id) {
        id -> Integer,
        parent -> Integer,
        child -> Integer,
    }
}

diesel::table! {
    visits(node, depth) {
        node -> Integer,
        #[sql_name = "hop count"]
        depth -> Integer,
    }
}

diesel::table! {
    jobs(id) {
        id -> Integer,
        queue -> Integer,
        priority -> Integer,
    }
}

diesel::table! {
    #[sql_name = "queue matches"]
    candidates(id) {
        #[sql_name = "candidate id"]
        id -> Integer,
    }
}

diesel::table! {
    selected(id) {
        #[sql_name = "selected id"]
        id -> Integer,
    }
}

diesel::view! { reachable { node -> Integer, } }

diesel::allow_tables_to_appear_in_same_query!(links, visits);
diesel::allow_tables_to_appear_in_same_query!(links, reachable);
diesel::allow_tables_to_appear_in_same_query!(jobs, candidates, selected);

#[test]
fn bounded_recursion_stops_after_the_requested_depth_on_a_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("walk.sqlite");
    let seed = Oracle::open(&path).unwrap();
    seed.execute_batch(
        "CREATE TABLE links(id INTEGER PRIMARY KEY, parent INTEGER NOT NULL, child INTEGER NOT NULL);
         INSERT INTO links(parent,child) VALUES (1,2),(2,3),(3,1),(7,8);",
    ).unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let walk = |start: i32, stop: i32| {
        block_on(db.read_with(move |conn| {
            let origin = diesel::select((start.into_sql::<Integer>(), 0_i32.into_sql::<Integer>()));
            let step = links::table
                .inner_join(visits::table.on(links::parent.eq(visits::node)))
                .filter(visits::depth.lt(stop))
                .select((links::child, visits::depth + 1));
            let result = visits::table
                .order(visits::depth)
                .select((visits::node, visits::depth));
            Ok(recursive(visits::table, origin, step)
                .apply(result)
                .load::<(i32, i32)>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(walk(2, 4), [(2, 0), (3, 1), (1, 2), (2, 3), (3, 4)]);
    assert_eq!(walk(3, 0), [(3, 0)]);
    assert_eq!(walk(7, 4), [(7, 0), (8, 1)]);
    block_on(db.close()).unwrap();
}

#[test]
fn a_live_recursive_union_reports_each_reachable_node_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reach.sqlite");
    Oracle::open(&path).unwrap().execute_batch(
        "CREATE TABLE links(id INTEGER PRIMARY KEY, parent INTEGER NOT NULL, child INTEGER NOT NULL);
         INSERT INTO links VALUES (1,1,2),(2,1,3),(3,2,4),(4,3,4),(5,4,1),(6,9,8);",
    ).unwrap();
    let db = block_on(Database::builder(path).track_keyed_updates().open()).unwrap();
    let walk = QueryFamily::tracked(|start: &i32, reader| {
        let seed = diesel::select(((*start).into_sql::<Integer>(),));
        let step = links::table
            .inner_join(reachable::view.on(links::parent.eq(reachable::node)))
            .select((links::child,));
        // A wrong UNION ALL must return duplicates, not hang the test on the cycle.
        let result = reachable::view.select(reachable::node).limit(10);
        let mut nodes =
            reader.load::<i32>(recursive_union(reachable::view, seed, step).apply(result))?;
        nodes.sort_unstable();
        Ok(nodes)
    });
    let mut sub = block_on(db.observe(walk.bind(1))).unwrap();
    assert!(matches!(block_on(sub.next()), Some(QueryState::Ready(v)) if *v == [1, 2, 3, 4]));
    block_on(db.execute_statement(diesel::update(links::table.find(6)).set(links::parent.eq(4))))
        .unwrap();
    assert!(matches!(block_on(sub.next()), Some(QueryState::Ready(v)) if *v == [1, 2, 3, 4, 8]));
    block_on(db.close()).unwrap();
}

fn queue() -> (tempfile::TempDir, Database, Oracle, Arc<AtomicUsize>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let oracle = Oracle::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE jobs(id INTEGER PRIMARY KEY, queue INTEGER NOT NULL, priority INTEGER NOT NULL);
         INSERT INTO jobs VALUES (1,7,10),(2,7,30),(3,8,40),(4,7,50),(99,99,999);
         CREATE TABLE removed(id INTEGER PRIMARY KEY);
         CREATE TRIGGER log_deleted AFTER DELETE ON jobs BEGIN INSERT INTO removed VALUES (old.id); END;",
    ).unwrap();
    let deletes = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&deletes);
    let db = block_on(
        Database::builder(path)
            .configure_connections(move |conn| {
                let counter = Arc::clone(&counter);
                conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
                    if let InstrumentationEvent::StartQuery { query, .. } = event
                        && query.to_string().contains("DELETE FROM")
                    {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                });
                Ok::<_, diesel::result::Error>(())
            })
            .open(),
    )
    .unwrap();
    (dir, db, oracle, deletes)
}

fn stored(oracle: &Oracle, sql: &str) -> Vec<i32> {
    oracle
        .prepare(sql)
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn a_delete_consumes_the_second_of_two_dependent_relations() {
    let (_dir, db, oracle, deletes) = queue();
    let purge = |queue: i32, minimum: i32| {
        block_on(db.write(move |conn| {
            let in_queue = jobs::table
                .filter(jobs::queue.eq(queue))
                .select((jobs::id,));
            let urgent = candidates::table
                .inner_join(jobs::table.on(candidates::id.eq(jobs::id)))
                .filter(jobs::priority.ge(minimum))
                .select((candidates::id,));
            let target = jobs::table.filter(jobs::id.eq_any(selected::table.select(selected::id)));
            cte(candidates::table, in_queue)
                .then(cte(selected::table, urgent))
                .apply(diesel::delete(target))
                .execute(conn)
        }))
        .unwrap()
    };
    assert_eq!(purge(7, 20), 2);
    assert_eq!(purge(7, 20), 0);
    assert_eq!(deletes.load(Ordering::Relaxed), 2);
    assert_eq!(
        stored(&oracle, "SELECT id FROM removed ORDER BY id"),
        [2, 4]
    );
    assert_eq!(
        stored(&oracle, "SELECT id FROM jobs ORDER BY id"),
        [1, 3, 99]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn an_inactive_cte_list_skips_submission_but_named_ctes_do_not_scope_an_outer_delete() {
    for (queue_id, minimum) in [(Some(-1), None), (None, Some(1000)), (Some(-1), Some(1000))] {
        let (_dir, db, oracle, deletes) = queue();
        let delete_all = |queue_id: Option<i32>, minimum: Option<i32>| {
            // No active definition: the application must not submit the write.
            if queue_id.is_none() && minimum.is_none() {
                return None;
            }
            Some(
                block_on(db.write(move |conn| {
                    let first = queue_id.map(|key| {
                        cte(
                            candidates::table,
                            jobs::table.filter(jobs::queue.eq(key)).select((jobs::id,)),
                        )
                    });
                    let second = minimum.map(|bound| {
                        cte(
                            selected::table,
                            jobs::table
                                .filter(jobs::priority.ge(bound))
                                .select((jobs::id,)),
                        )
                    });
                    // Deliberately unfiltered. Neither named relation is referenced.
                    let unfiltered = diesel::delete(jobs::table);
                    match (first, second) {
                        (Some(a), Some(b)) => a.then(b).apply(unfiltered).execute(conn),
                        (Some(a), None) => a.apply(unfiltered).execute(conn),
                        (None, Some(b)) => b.apply(unfiltered).execute(conn),
                        (None, None) => unreachable!("at least one definition is active"),
                    }
                }))
                .unwrap(),
            )
        };

        assert_eq!(delete_all(None, None), None);
        assert_eq!(deletes.load(Ordering::Relaxed), 0);
        assert_eq!(
            stored(&oracle, "SELECT id FROM jobs ORDER BY id"),
            [1, 2, 3, 4, 99]
        );
        // All active CTEs select zero rows; they cannot protect the sentinel.
        assert_eq!(delete_all(queue_id, minimum), Some(5));
        assert_eq!(deletes.load(Ordering::Relaxed), 1);
        assert_eq!(
            stored(&oracle, "SELECT id FROM removed ORDER BY id"),
            [1, 2, 3, 4, 99]
        );
        assert_eq!(
            stored(&oracle, "SELECT id FROM jobs ORDER BY id"),
            Vec::<i32>::new()
        );
        block_on(db.close()).unwrap();
    }
}
