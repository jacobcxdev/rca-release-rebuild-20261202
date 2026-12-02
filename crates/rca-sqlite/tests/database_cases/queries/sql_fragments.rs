//! Composes a report from two independent aliases and bound formatting values.

use diesel::{prelude::*, sql_types::Text, sqlite::Sqlite};
use futures_executor::block_on;
use rca_sqlite::{Database, Fragment};
use rusqlite::Connection;

diesel::table! {
    people(id) {
        id -> Integer,
        #[sql_name = "display`name"]
        label -> Text,
    }
}

diesel::table! {
    tasks(id) {
        id -> Integer,
        author -> Integer,
        reviewer -> Nullable<Integer>,
        title -> Text,
    }
}

diesel::allow_tables_to_appear_in_same_query!(tasks, people);

#[test]
fn task_lines_keep_two_aliases_and_nested_parameters_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(
        "CREATE TABLE people(id INTEGER PRIMARY KEY, [display`name] TEXT NOT NULL);
         CREATE TABLE tasks(id INTEGER PRIMARY KEY, author INTEGER NOT NULL, reviewer INTEGER, title TEXT NOT NULL);
         INSERT INTO people VALUES(1,'Ana'),(2,'Ivo');
         INSERT INTO tasks VALUES(7,1,2,'Paper'),(9,2,NULL,'Glass');",
    ).unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let (rows, sql) = block_on(db.read_with(|conn| {
        let (author, reviewer) = diesel::alias!(people as author, people as reviewer);
        // This is report content, not SQL syntax or a schema name.
        let missing = "private 'review' -- ?";
        let reviewer_name = Fragment::<Text>::new("coalesce(")
            .expression(reviewer.field(people::label).nullable(), ", ")
            .bind::<Text, _>(missing, ")");
        let line = Fragment::<Text>::new("")
            .expression(tasks::title, " || ")
            .bind::<Text, _>(" by ", " || ")
            .expression(author.field(people::label), " || ")
            .bind::<Text, _>("; review: ", " || ")
            .expression(reviewer_name, "");
        assert!(!format!("{line:?}").contains(missing));

        let query = tasks::table
            .inner_join(author.on(tasks::author.eq(author.field(people::id))))
            .left_join(reviewer.on(tasks::reviewer.eq(reviewer.field(people::id).nullable())))
            .order(tasks::id)
            .select(line);
        // Diesel's explicit debug_query prints bindings. Inspect only its SQL
        // part; the application's default fragment Debug must not expose them.
        let rendered = diesel::debug_query::<Sqlite, _>(&query).to_string();
        let (sql, _) = rendered.split_once(" -- binds: ").unwrap();
        assert!(!sql.contains(missing));
        Ok((query.load::<String>(conn)?, sql.to_owned()))
    }))
    .unwrap();

    assert!(sql.contains("`author`.`display``name`"));
    assert!(sql.contains("`reviewer`.`display``name`"));
    assert_eq!(sql.matches('?').count(), 3);
    assert_eq!(
        rows,
        [
            "Paper by Ana; review: Ivo",
            "Glass by Ivo; review: private 'review' -- ?"
        ]
    );
    // The second connection independently checks the IDs behind both roles.
    let assigned: (i32, i32) = oracle
        .query_row(
            "SELECT author,reviewer FROM tasks WHERE title='Paper'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(assigned, (1, 2));
    block_on(db.close()).unwrap();
}

#[test]
fn same_rust_shape_can_hold_different_sql_around_an_aggregate() {
    use diesel::{connection::SimpleConnection as _, dsl::count_star, sql_types::BigInt};

    let db = block_on(Database::temporary().open()).unwrap();
    block_on(db.write(|conn| {
        conn.batch_execute("CREATE TABLE tasks(id INTEGER); INSERT INTO tasks VALUES(1),(2),(3)")
    }))
    .unwrap();
    let result = block_on(db.read_with(|conn| {
        let total = |operator| {
            tasks::table.select(
                Fragment::<BigInt>::new("")
                    .expression(count_star(), operator)
                    .bind::<BigInt, _>(2_i64, ""),
            )
        };
        Ok((
            total(" + ").get_result::<i64>(conn)?,
            total(" - ").get_result::<i64>(conn)?,
            total(" * ").get_result::<i64>(conn)?,
        ))
    }))
    .unwrap();
    assert_eq!(result, (5, 1, 6));
    block_on(db.close()).unwrap();
}
