//! Resolves generated query types through the renamed SQLite dependency alone.

mod schema {
    use r#gen::diesel;
    include!("schema/generated-schema.rs");
}

#[test]
fn unchanged_cli_schema_selects_a_renamed_column() {
    use r#gen::diesel::{connection::SimpleConnection, prelude::*};
    use schema::entries;

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    conn.batch_execute(
        r#"CREATE TABLE entries(id INTEGER PRIMARY KEY, "display.title-v1" TEXT NOT NULL,
                                note TEXT NOT NULL, payload TEXT NOT NULL);
           INSERT INTO entries VALUES (7, 'fern', 'note', 'payload');"#,
    )
    .unwrap();
    let title = entries::table
        .find(7)
        .select(entries::display_title_v1)
        .first::<String>(&mut conn)
        .unwrap();
    assert_eq!(title, "fern");
}

mod library {
    use r#gen::diesel::{
        connection::SimpleConnection,
        prelude::*,
        sql_types::{Integer, Text},
    };

    r#gen::diesel::table! {
        books (id) {
            id -> Integer,
            title -> Text,
            archived_at -> Nullable<Integer>,
        }
    }

    #[r#gen::diesel::declare_sql_function]
    extern "SQL" {
        fn length(title: Text) -> Integer;
    }

    #[r#gen::diesel::dsl::auto_type]
    fn selected() -> _ {
        books::table.filter(books::archived_at.is_null())
    }

    #[test]
    fn an_inferred_filter_projects_a_declared_sql_function() {
        let mut conn = SqliteConnection::establish(":memory:").unwrap();
        conn.batch_execute(
            "CREATE TABLE books(id INTEGER PRIMARY KEY, title TEXT NOT NULL, archived_at INTEGER);
             INSERT INTO books VALUES (1, 'fern', 1), (2, 'é🍃', NULL);",
        )
        .unwrap();

        let lengths = selected()
            .select(length(books::title))
            .load::<i32>(&mut conn)
            .unwrap();
        assert_eq!(lengths, [2]);
    }
}
