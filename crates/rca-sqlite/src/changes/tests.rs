//! Compares coalesced writer receipts with independently chosen physical keys.

use super::{Changes, ROW_LIMIT};

fn update(table: &str, id: i64, origin: i64) -> Changes {
    Changes::PendingUpdate {
        table: table.into(),
        id,
        origin,
    }
}

fn disjoint(changes: &Changes, table: &str, id: i64) -> Option<bool> {
    changes.confirmed_disjoint(|changed, row| !changed.eq_ignore_ascii_case(table) || row != id)
}

#[test]
fn only_rows_in_the_confirmed_union_intersect() {
    let mut first = update("items", 4, 7);
    first.merge(update("ITEMS", 4, 7));
    assert_eq!(first, update("items", 4, 7));
    first.merge(update("items", -2, 7));
    let mut second = update("other", 4, 7);
    second.merge(update("ITEMS", -2, 7));
    first.merge(second);
    assert!(first.is_pending());
    assert_eq!(disjoint(&first, "items", 4), None);
    assert!(first.clone().confirmed(8).is_none());
    let confirmed = first.confirmed(7).unwrap();
    assert_eq!(disjoint(&confirmed, "ITEMS", 4), Some(false));
    assert_eq!(disjoint(&confirmed, "items", -2), Some(false));
    assert_eq!(disjoint(&confirmed, "other", 4), Some(false));
    assert_eq!(disjoint(&confirmed, "other", -2), Some(true));
    assert_eq!(disjoint(&confirmed, "third", 4), Some(true));
    assert_eq!(disjoint(&confirmed, "items", 5), Some(true));
    // A whole-table reader excludes no row in that table.
    assert_eq!(
        confirmed.confirmed_disjoint(|table, _| table != "other"),
        Some(false)
    );
}

#[test]
fn the_same_row_number_in_two_tables_is_two_distinct_changes() {
    let mut pending = update("posts", 3, 11);
    pending.merge(update("tags", 3, 11));
    let cut = pending.confirmed(11).unwrap();
    assert_eq!(disjoint(&cut, "posts", 3), Some(false));
    assert_eq!(disjoint(&cut, "tags", 3), Some(false));
    assert_eq!(disjoint(&cut, "tags", 4), Some(true));
    assert_eq!(disjoint(&cut, "users", 3), Some(true));
}

#[test]
fn a_duplicate_at_capacity_stays_precise_but_one_new_row_widens() {
    let mut changes = Changes::None;
    for id in 0..i64::try_from(ROW_LIMIT).unwrap() {
        changes.merge(update("items", id, 9));
    }
    changes.merge(update("ITEMS", 0, 9));
    let full = changes.clone().confirmed(9).unwrap();
    assert_eq!(disjoint(&full, "items", 0), Some(false));
    assert_eq!(disjoint(&full, "other", 0), Some(true));
    changes.merge(update("other", 0, 9));
    changes.merge(update("items", 0, 9));
    assert_eq!(changes, Changes::All);
}

#[test]
fn uncertified_work_or_another_origin_widens_the_whole_batch() {
    let mut other_origin = update("items", 1, 8);
    other_origin.merge(update("other", 2, 8));
    for next in [Changes::All, update("items", 1, 8), other_origin] {
        let mut first = update("items", 1, 7);
        first.merge(update("items", 2, 7));
        first.merge(next);
        assert_eq!(first, Changes::All);
        assert_eq!(disjoint(&first, "third", 4), None);
        assert!(first.confirmed(7).is_none());
    }
}
