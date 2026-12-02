//! Exercises application filters, nested queries, and ordering on managed readers.

use diesel::{
    connection::SimpleConnection,
    dsl::{case_when, exists, sql},
    prelude::*,
    sql_types::{Bool, Integer, Nullable, Text},
    sqlite::Sqlite,
};
use futures_executor::block_on;
use rca_sqlite::Database;

diesel::table! {
    tasks(id) {
        id -> Integer,
        parent -> Nullable<Integer>,
        title -> Nullable<Text>,
        points -> Integer,
    }
}

diesel::define_sql_function!(fn length(value: Nullable<Text>) -> Nullable<Integer>);

fn fixture(dir: &tempfile::TempDir) -> Database {
    block_on(
        Database::builder(dir.path().join("tasks.sqlite"))
            .create_if_missing(true)
            .migrate(|conn| {
                conn.batch_execute(
                    "CREATE TABLE tasks(id INTEGER PRIMARY KEY, parent INTEGER,
                                        title TEXT, points INTEGER NOT NULL);
                     INSERT INTO tasks VALUES
                        (1,NULL,NULL,-3),(2,1,'',0),(3,1,'é',2),
                        (4,2,'O''Brien 10%',3),(5,NULL,'O''Brien 10x',3)",
                )
            })
            .open(),
    )
    .unwrap()
}

#[test]
fn filters_preserve_literal_patterns_and_nullable_arithmetic() {
    use self::tasks::dsl::*;
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let (literal, wildcard, measures) = block_on(db.read_with(|conn| {
        let literal = tasks
            .filter(title.like("O'Brien 10!%").escape('!'))
            .select((id, title.concat(" complete")))
            .order(id)
            .load::<(i32, Option<String>)>(conn)?;
        let wildcard = tasks
            .filter(sql::<Nullable<Bool>>("title GLOB ").bind::<Text, _>("O'Brien 10?"))
            .select(id)
            .order(id)
            .load::<i32>(conn)?;
        let measures = tasks
            .filter(id.between(1, 3))
            .order(id)
            .select((
                id,
                parent.is(None::<i32>),
                parent.is_not(None::<i32>),
                (id / points).nullable(),
            ))
            .load::<(i32, bool, bool, Option<i32>)>(conn)?;
        Ok((literal, wildcard, measures))
    }))
    .unwrap();
    assert_eq!(literal, [(4, Some("O'Brien 10% complete".to_owned()))]);
    assert_eq!(wildcard, [4, 5]);
    assert_eq!(
        measures,
        [
            (1, true, false, Some(0)),
            (2, false, true, None),
            (3, false, true, Some(1))
        ]
    );
    block_on(db.close()).unwrap();
}

#[test]
fn compound_assignment_changes_only_the_selected_signed_value() {
    use self::tasks::dsl::*;
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    block_on(db.write(|conn| {
        // Set one bit and clear another on the installed value, not a stale copy.
        let adjusted = sql::<Integer>("(points | ")
            .bind::<Integer, _>(2)
            .sql(") & ~")
            .bind::<Integer, _>(4);
        diesel::update(tasks.find(1))
            .set(points.eq(adjusted))
            .execute(conn)
    }))
    .unwrap();
    let values = block_on(db.read_with(|conn| {
        Ok(tasks
            .filter(id.between(1, 2))
            .select((
                id,
                points,
                sql::<Integer>("-points"),
                sql::<Integer>("points << 1"),
                sql::<Integer>("points >> 1"),
            ))
            .order(id)
            .load::<(i32, i32, i32, i32, i32)>(conn)?)
    }))
    .unwrap();
    assert_eq!(values, [(1, -5, 5, -10, -3), (2, 0, 0, 0, 0)]);
    block_on(db.close()).unwrap();
}

#[test]
fn membership_and_correlated_children_use_the_current_rows() {
    use self::tasks::dsl::*;
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let membership = block_on(db.read_with(|conn| {
        Ok(tasks
            .order(id)
            .select((
                id,
                parent.eq_any(Vec::<Option<i32>>::new()),
                parent.ne_all(Vec::<Option<i32>>::new()),
                parent.eq_any([Some(1), None]),
                parent.ne_all([Some(1), None]),
            ))
            .load::<(i32, Option<bool>, Option<bool>, Option<bool>, Option<bool>)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        membership,
        [
            (1, Some(false), Some(true), None, None),
            (2, Some(false), Some(true), Some(true), Some(false)),
            (3, Some(false), Some(true), Some(true), Some(false)),
            (4, Some(false), Some(true), None, None),
            (5, Some(false), Some(true), None, None),
        ]
    );

    let children = || {
        block_on(db.read_with(|conn| {
            let child = diesel::alias!(self::tasks as child);
            let matches_parent = child.filter(child.field(parent).eq(id.nullable()));
            let parent_ids = tasks
                .filter(id.nullable().eq_any(child.select(child.field(parent))))
                .select(id)
                .order(id)
                .load::<i32>(conn)?;
            let first_child = tasks
                .filter(exists(matches_parent.select(child.field(id))))
                .select((
                    id,
                    matches_parent
                        .select(child.field(id))
                        .order(child.field(id))
                        .single_value(),
                ))
                .order(id)
                .load::<(i32, Option<i32>)>(conn)?;
            Ok((parent_ids, first_child))
        }))
        .unwrap()
    };
    assert_eq!(children(), (vec![1, 2], vec![(1, Some(2)), (2, Some(4))]));
    block_on(db.write(|conn| {
        diesel::update(tasks.find(4))
            .set(parent.eq(5))
            .execute(conn)
    }))
    .unwrap();
    assert_eq!(children(), (vec![1, 5], vec![(1, Some(2)), (5, Some(4))]));
    block_on(db.close()).unwrap();
}

#[test]
fn conditional_labels_and_caller_priorities_preserve_nulls_and_first_match() {
    use self::tasks::dsl::*;
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let labels = block_on(db.read_with(|conn| {
        Ok(tasks
            .filter(title.is_null().or(length(title).lt(2)))
            .order((length(title), id))
            .select((
                id,
                length(title),
                sql::<Nullable<Integer>>("length(CAST(title AS BLOB))"),
                case_when(id.lt(3), title),
                case_when(id.lt(3), title).otherwise(Some("fallback")),
                sql::<Text>("coalesce(nullif(title, ''), ")
                    .bind::<Text, _>("untitled")
                    .sql(")"),
            ))
            .load::<(
                i32,
                Option<i32>,
                Option<i32>,
                Option<String>,
                Option<String>,
                String,
            )>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        labels,
        [
            (1, None, None, None, None, "untitled".to_owned()),
            (
                2,
                Some(0),
                Some(0),
                Some(String::new()),
                Some(String::new()),
                "untitled".to_owned()
            ),
            (
                3,
                Some(1),
                Some(2),
                None,
                Some("fallback".to_owned()),
                "é".to_owned()
            ),
        ]
    );

    let ranked = |priority: Vec<i32>| {
        block_on(db.read_with(move |conn| {
            // Wrap the last preference first: the first occurrence of an ID wins.
            let mut rank: Box<
                dyn BoxableExpression<self::tasks::table, Sqlite, SqlType = Integer>,
            > = Box::new(i32::MAX.into_sql::<Integer>());
            for (position, key) in priority.into_iter().enumerate().rev() {
                rank = Box::new(
                    case_when(
                        id.eq(key),
                        i32::try_from(position).unwrap().into_sql::<Integer>(),
                    )
                    .otherwise(rank),
                );
            }
            Ok(tasks.select(id).order((rank, id)).load::<i32>(conn)?)
        }))
        .unwrap()
    };
    assert_eq!(ranked(vec![4, 2, 4, 99]), [4, 2, 1, 3, 5]);
    assert_eq!(ranked(vec![]), [1, 2, 3, 4, 5]);
    block_on(db.close()).unwrap();
}
