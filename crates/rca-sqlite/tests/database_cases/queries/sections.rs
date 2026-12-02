//! Exercises both views of one ordered query through an ordinary distinct observation.

use std::{
    ptr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use diesel::{
    Connection as _,
    connection::{DefaultLoadingMode, InstrumentationEvent},
    prelude::*,
    sql_types::{Bool, Integer, Nullable, Text},
};
use futures_executor::block_on;
use futures_util::FutureExt;
use rca_sqlite::{Database, FieldState, LiveField, QueryState, ReadResult, Request, Sectioned};
use rusqlite::Connection;

#[derive(Debug, PartialEq, Eq, QueryableByName)]
struct Card {
    #[diesel(sql_type = Integer)]
    id: i32,
    #[diesel(sql_type = Text)]
    lane_title: String,
}

#[derive(QueryableByName)]
struct Joined {
    #[diesel(sql_type = Nullable<Text>)]
    lane_key: Option<String>,
    #[diesel(embed)]
    card: Card,
}

type Cards = Sectioned<Option<String>, Card>;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Layout {
    ByLane,
    Flat,
}

impl Request for Layout {
    type Output = Cards;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Cards> {
        let rows = diesel::sql_query(
            "SELECT c.id, l.code AS lane_key, coalesce(l.title,'Unassigned') AS lane_title
             FROM cards c LEFT JOIN lanes l ON l.id = c.lane_id
             ORDER BY l.code COLLATE NOCASE DESC NULLS LAST, c.rank, c.id",
        )
        .load_iter::<Joined, DefaultLoadingMode>(conn)?;
        Ok(match self {
            Self::ByLane => rows
                .map(|row| row.map(|r| (r.lane_key, r.card)))
                .collect::<QueryResult<_>>()?,
            Self::Flat => Cards::unsectioned(
                rows.map(|row| row.map(|r| r.card))
                    .collect::<QueryResult<_>>()?,
            ),
        })
    }
}

fn open() -> (tempfile::TempDir, Database, Connection, Arc<AtomicUsize>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lanes.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle
        .execute_batch(
            "CREATE TABLE lanes(id INTEGER PRIMARY KEY, code TEXT NOT NULL, title TEXT NOT NULL);
             CREATE TABLE cards(id INTEGER PRIMARY KEY, lane_id INTEGER, rank INTEGER NOT NULL,
                                marked INTEGER NOT NULL DEFAULT 0);
             INSERT INTO lanes VALUES(10,'A','Inbox'),(20,'a','Inbox'),(30,'0','Later');
             INSERT INTO cards(id,lane_id,rank)
             VALUES(1,10,10),(2,20,20),(3,10,30),(4,30,0),(5,NULL,0);",
        )
        .unwrap();
    let selects = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&selects);
    let db = block_on(
        Database::builder(&path)
            .configure_connections(move |conn| {
                let counter = Arc::clone(&counter);
                conn.set_instrumentation(move |event: InstrumentationEvent<'_>| {
                    if let InstrumentationEvent::FinishQuery {
                        query, error: None, ..
                    } = event
                        && query.to_string().starts_with("SELECT c.id,")
                    {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                });
                Ok::<_, diesel::result::Error>(())
            })
            .open(),
    )
    .unwrap();
    (dir, db, oracle, selects)
}

fn ready<T>(state: QueryState<T>) -> Arc<T> {
    let QueryState::Ready(result) = state else {
        panic!("expected a successful card query: {state:?}")
    };
    result
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct RankThreshold(i32);

impl Request for RankThreshold {
    type Output = Sectioned<bool, Card>;

    fn fetch(&self, conn: &mut SqliteConnection) -> ReadResult<Self::Output> {
        #[derive(QueryableByName)]
        struct Classified {
            #[diesel(sql_type = Bool)]
            meets_threshold: bool,
            #[diesel(embed)]
            card: Card,
        }

        let rows = diesel::sql_query(
            "SELECT c.id, coalesce(l.title,'Unassigned') AS lane_title,
                    CASE WHEN c.rank >= ? THEN 1 ELSE 0 END AS meets_threshold
             FROM cards c LEFT JOIN lanes l ON l.id = c.lane_id ORDER BY c.id",
        )
        .bind::<Integer, _>(self.0)
        .load_iter::<Classified, DefaultLoadingMode>(conn)?;
        Ok(rows
            .map(|row| row.map(|r| (r.meets_threshold, r.card)))
            .collect::<QueryResult<_>>()?)
    }
}

#[test]
fn computed_section_key_changes_without_changing_the_displayed_rows() {
    let (_dir, db, _oracle, _selects) = open();
    let request = RankThreshold(20);
    let direct = block_on(db.read(request)).unwrap();
    let membership = |result: &Sectioned<bool, Card>| {
        result
            .sections()
            .map(|s| (*s.key(), ids(s.rows())))
            .collect::<Vec<_>>()
    };
    let initial = [(false, vec![1, 4, 5]), (true, vec![2, 3])];
    assert_eq!(membership(&direct), initial);
    assert_eq!(ids(direct.rows()), [1, 2, 3, 4, 5]);
    // The same displayed lane title occurs on both sides of the rank boundary.
    assert_eq!(direct.rows()[0].lane_title, "Inbox");
    assert_eq!(direct.rows()[1].lane_title, "Inbox");

    let mut live = block_on(db.observe(request)).unwrap();
    let before = ready(block_on(live.next()).unwrap());
    assert_eq!(before.as_ref(), &direct);
    let after = ready(crate::next_after(&mut live, || {
        write(&db, "UPDATE cards SET rank=19 WHERE id=2");
    }));
    assert_eq!(after.rows(), direct.rows());
    assert_eq!(
        membership(&after),
        [(false, vec![1, 2, 4, 5]), (true, vec![3])]
    );
    assert_eq!(membership(&before), initial);
    block_on(db.close()).unwrap();
}

fn ids<'a>(rows: impl IntoIterator<Item = &'a Card>) -> Vec<i32> {
    rows.into_iter().map(|card| card.id).collect()
}

fn groups(result: &Cards) -> Vec<(Option<&str>, Vec<i32>)> {
    result
        .sections()
        .map(|section| (section.key().as_deref(), ids(section.rows())))
        .collect()
}

fn write(db: &Database, sql: &'static str) {
    assert_eq!(
        block_on(db.write(move |conn| diesel::sql_query(sql).execute(conn))).unwrap(),
        1
    );
}

#[test]
fn distinct_delivery_preserves_flat_order_section_membership_and_the_selected_card() {
    let (_dir, db, oracle, selects) = open();
    let mut live = block_on(db.observe(Layout::ByLane)).unwrap();
    let initial = ready(block_on(live.next()).unwrap());
    assert_eq!(ids(initial.rows()), [1, 2, 3, 4, 5]);
    let initial_groups = [
        (Some("A"), vec![1, 3]),
        (Some("a"), vec![2]),
        (Some("0"), vec![4]),
        (None, vec![5]),
    ];
    assert_eq!(groups(&initial), initial_groups);
    let second = initial.sections().nth(1).unwrap();
    let displayed = second.rows().next().unwrap();
    assert!(ptr::eq(
        ptr::from_ref(displayed),
        ptr::from_ref(&initial.rows()[1])
    ));
    assert_eq!(displayed.lane_title, initial.rows()[0].lane_title);
    let selected_id = displayed.id;
    assert_eq!(selects.load(Ordering::Relaxed), 1);

    let reordered = ready(crate::next_after(&mut live, || {
        write(&db, "UPDATE cards SET rank=40 WHERE id=2");
    }));
    assert_eq!(ids(reordered.rows()), [1, 3, 2, 4, 5]);
    assert_eq!(groups(&reordered), initial_groups);

    // The two lane keys now coincide, but the joined title and flat sequence do not change.
    let merged = ready(crate::next_after(&mut live, || {
        write(&db, "UPDATE lanes SET code='A' WHERE id=20");
    }));
    assert_eq!(merged.rows(), reordered.rows());
    assert_eq!(
        groups(&merged),
        [
            (Some("A"), vec![1, 3, 2]),
            (Some("0"), vec![4]),
            (None, vec![5]),
        ]
    );
    assert!(merged.section(&Some("a".to_owned())).is_none());
    assert_eq!(ids(merged.section(&None).unwrap().rows()), [5]);
    assert_eq!(ids(initial.rows()), [1, 2, 3, 4, 5]);
    assert_eq!(groups(&initial), initial_groups);

    let changed = block_on(db.write(move |conn| {
        diesel::sql_query("UPDATE cards SET marked=1 WHERE id=?")
            .bind::<Integer, _>(selected_id)
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(changed, 1);
    let marked: Vec<i32> = oracle
        .prepare("SELECT id FROM cards WHERE marked=1 ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(marked, [2]);
    block_on(db.close()).unwrap();
}

#[test]
fn layouts_have_separate_request_identities_and_equal_results_do_not_wake_distinct_readers() {
    let (_dir, db, _oracle, selects) = open();
    let mut distinct = block_on(db.observe(Layout::ByLane)).unwrap();
    let before = ready(block_on(distinct.next()).unwrap());
    let mut latest = block_on(db.observe_latest(Layout::ByLane)).unwrap();
    assert!(Arc::ptr_eq(
        &before,
        &ready(block_on(latest.next()).unwrap())
    ));
    assert_eq!(selects.load(Ordering::Relaxed), 1);

    let mut flat = block_on(db.observe(Layout::Flat)).unwrap();
    let unsectioned = ready(block_on(flat.next()).unwrap());
    assert_eq!(unsectioned.rows(), before.rows());
    assert_eq!(unsectioned.sections().len(), 0);
    assert!(unsectioned.section(&None).is_none());

    // Rank is read by SQL, but this new value leaves both views unchanged.
    let reevaluated = ready(crate::next_after(&mut latest, || {
        write(&db, "UPDATE cards SET rank=11 WHERE id=1");
    }));
    assert_eq!(reevaluated, before);
    assert!(distinct.next().now_or_never().is_none());

    let empty = ready(crate::next_after(&mut distinct, || {
        assert_eq!(
            block_on(db.write(|conn| diesel::sql_query("DELETE FROM cards").execute(conn)))
                .unwrap(),
            5
        );
    }));
    assert_eq!(empty.rows().len(), 0);
    assert_eq!(empty.sections().len(), 0);
    assert!(empty.section(&None).is_none());
    block_on(db.close()).unwrap();
}

#[test]
fn section_diagnostics_count_interleaved_rows_without_formatting_their_contents() {
    #[derive(PartialEq, Eq, Hash)]
    struct Folder(&'static str);
    impl std::fmt::Debug for Folder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("private folder")
        }
    }
    // This application deliberately does not implement Debug for a private row.
    struct Note(&'static str);

    let grouped: Sectioned<_, _> = [
        (Folder("unlisted"), Note("first draft")),
        (Folder("inbox"), Note("other note")),
        (Folder("unlisted"), Note("last draft")),
    ]
    .into_iter()
    .collect();
    let section = grouped.section(&Folder("unlisted")).unwrap();
    assert!(
        section
            .rows()
            .map(|note| note.0)
            .eq(["first draft", "last draft"])
    );
    let description = format!("{section:?}");
    assert!(description.contains("private folder") && description.contains("row_count: 2"));
    for private in ["unlisted", "first draft", "last draft"] {
        assert!(!description.contains(private));
    }
}

#[test]
fn equality_ignores_storage_positions_when_neither_view_changes() {
    let sections = |keys: [char; 4]| {
        keys.into_iter()
            .map(|key| (key, 0))
            .collect::<Sectioned<_, _>>()
    };
    assert_eq!(
        sections(['a', 'b', 'a', 'b']),
        sections(['a', 'b', 'b', 'a'])
    );
    let grouped = sections(['a', 'b', 'a', 'b']);
    // Identical visible rows do not make two different section keys interchangeable.
    assert_ne!(
        grouped.section(&'a').unwrap(),
        grouped.section(&'b').unwrap()
    );
}

#[test]
fn one_reader_rebinds_both_views_when_sectioning_is_toggled() {
    let (_dir, db, _oracle, _selects) = open();
    let field = LiveField::new();
    let reader = field.reader();
    let snapshot = || match reader.snapshot() {
        FieldState::Observed(state) => ready(state),
        other => panic!("expected the selected card layout: {other:?}"),
    };

    assert!(block_on(field.replace(&db, Layout::ByLane)));
    let grouped = snapshot();
    assert_eq!(ids(grouped.rows()), [1, 2, 3, 4, 5]);
    assert_eq!(grouped.sections().len(), 4);
    assert!(block_on(field.replace(&db, Layout::Flat)));
    let flat = snapshot();
    assert_eq!(flat.rows(), grouped.rows());
    assert_eq!(flat.sections().len(), 0);

    assert!(block_on(field.replace(&db, Layout::ByLane)));
    let restored = snapshot();
    assert_eq!(restored, grouped);
    assert_eq!(
        ids(grouped.section(&Some("A".to_owned())).unwrap().rows()),
        [1, 3]
    );
    assert_eq!(flat.sections().len(), 0);
    block_on(db.close()).unwrap();
}
