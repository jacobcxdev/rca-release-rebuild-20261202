//! Distinguishes an omitted draft field, a bound NULL, and an absent joined row.

use diesel::{
    prelude::*,
    result::{DatabaseErrorKind, Error as DieselError},
    sql_types::{Nullable, Text},
};
use futures_executor::block_on;
use rca_sqlite::{Database, WriteError};
use rusqlite::Connection;

// The installed table has no declared key. Diesel's table declaration needs
// one; SQLite's implicit rowid is not part of the draft or its domain identity.
diesel::table! {
    messages (rowid) {
        rowid -> BigInt,
        subject -> Text,
        tag -> Nullable<Text>,
        channel -> Text,
        author -> Text,
    }
}

#[derive(Queryable, Selectable)]
#[cfg_attr(feature = "derive", derive(rca_sqlite::Draft), draft(name = Draft))]
#[diesel(table_name = messages)]
struct Message {
    subject: String,
    #[cfg_attr(feature = "derive", draft(default))]
    tag: Option<String>,
    #[cfg_attr(feature = "derive", draft(default))]
    channel: String,
    #[cfg_attr(feature = "derive", draft(default))]
    author: String,
}

// Run the same insert and readback checks when callers use Diesel without RCA's derive.
#[cfg(not(feature = "derive"))]
#[derive(Insertable)]
#[diesel(table_name = messages)]
struct Draft {
    subject: String,
    #[expect(
        clippy::option_option,
        reason = "Diesel omits None and writes SQL NULL for Some(None)"
    )]
    tag: Option<Option<String>>,
    channel: Option<String>,
    author: Option<String>,
}

diesel::table! {
    aliases (code) {
        code -> Nullable<Text>,
        subject -> Text,
    }
}

diesel::allow_tables_to_appear_in_same_query!(messages, aliases);

#[derive(Debug, PartialEq, Eq, Queryable, Selectable)]
#[diesel(table_name = aliases)]
struct Alias {
    // A present row always has a subject, even when its declared key is NULL.
    subject: String,
    code: Option<String>,
}

const MESSAGES: &str = "CREATE TABLE messages(
    subject TEXT NOT NULL, tag TEXT DEFAULT 'Inbox',
    channel TEXT NOT NULL DEFAULT 'mail',
    author TEXT NOT NULL ON CONFLICT REPLACE DEFAULT 'system'
);";

#[test]
fn omitted_and_null_drafts_follow_the_installed_columns_conflict_policies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("messages.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(MESSAGES).unwrap();
    let db = block_on(Database::open(path)).unwrap();

    let returned = block_on(db.write(|conn| {
        let mut returned = Vec::new();
        for draft in [
            Draft {
                subject: "assigned".into(),
                tag: Some(None),
                channel: Some("chat".into()),
                author: Some(String::new()),
            },
            Draft {
                subject: "omitted".into(),
                tag: None,
                channel: None,
                author: None,
            },
        ] {
            let row = diesel::insert_into(messages::table)
                .values(draft)
                .returning(Message::as_returning())
                .get_result::<Message>(conn)?;
            returned.push((row.subject, row.tag, row.channel, row.author));
        }
        // The typed draft cannot bind NULL to author. An existing SQL client
        // can; this column's conflict policy substitutes its declared default.
        diesel::sql_query("INSERT INTO messages(subject, author) VALUES (?,?)")
            .bind::<Text, _>("replacement")
            .bind::<Nullable<Text>, _>(None::<&str>)
            .execute(conn)?;
        Ok::<_, DieselError>(returned)
    }))
    .unwrap();

    let rejected = block_on(db.write(|conn| {
        diesel::sql_query("INSERT INTO messages(subject, channel) VALUES (?,?)")
            .bind::<Text, _>("rejected")
            .bind::<Nullable<Text>, _>(None::<&str>)
            .execute(conn)
    }))
    .unwrap_err();
    assert!(matches!(
        rejected,
        WriteError::Rejected(DieselError::DatabaseError(
            DatabaseErrorKind::NotNullViolation,
            _
        ))
    ));
    block_on(db.close()).unwrap();

    let stored = oracle
        .prepare("SELECT subject, tag, channel, author FROM messages ORDER BY subject")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        stored,
        [
            (
                "assigned".to_owned(),
                None,
                "chat".to_owned(),
                String::new()
            ),
            (
                "omitted".to_owned(),
                Some("Inbox".to_owned()),
                "mail".to_owned(),
                "system".to_owned()
            ),
            (
                "replacement".to_owned(),
                Some("Inbox".to_owned()),
                "mail".to_owned(),
                "system".to_owned()
            ),
        ]
    );
    assert_eq!(returned.as_slice(), &stored[..2]);
}

#[test]
fn an_outer_join_keeps_a_present_row_whose_declared_key_is_null() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("aliases.sqlite");
    let oracle = Connection::open(&path).unwrap();
    oracle.execute_batch(MESSAGES).unwrap();
    // In a non-STRICT rowid table, a TEXT PRIMARY KEY accepts NULL unless
    // declared NOT NULL. The subject is the join's presence witness.
    oracle
        .execute_batch(
            "CREATE TABLE aliases(code TEXT PRIMARY KEY, subject TEXT NOT NULL);
             INSERT INTO messages(subject) VALUES('assigned'),('pending'),('unknown');
             INSERT INTO aliases VALUES('ABC','assigned'),(NULL,'pending');",
        )
        .unwrap();
    let db = block_on(Database::open(path)).unwrap();
    let rows = block_on(db.read_with(|conn| {
        Ok(messages::table
            .left_join(aliases::table.on(messages::subject.eq(aliases::subject)))
            .order(messages::subject)
            .select((messages::subject, Option::<Alias>::as_select()))
            .load::<(String, Option<Alias>)>(conn)?)
    }))
    .unwrap();
    assert_eq!(
        rows,
        [
            (
                "assigned".to_owned(),
                Some(Alias {
                    subject: "assigned".into(),
                    code: Some("ABC".into())
                })
            ),
            (
                "pending".to_owned(),
                Some(Alias {
                    subject: "pending".into(),
                    code: None
                })
            ),
            ("unknown".to_owned(), None),
        ]
    );
    block_on(db.close()).unwrap();
}
